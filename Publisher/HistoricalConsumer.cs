using RabbitMQ;
using System.Diagnostics;

namespace Publisher
{
    public class HistoricalConsumer
    {
        private readonly DualQueueBroker _broker;
        private readonly QueueType _queueType;
        private readonly CancellationTokenSource _cts;
        private readonly int _messagesPerSecond;
        private bool _isRunning;

        public HistoricalConsumer(DualQueueConfig config, QueueType queueType, int messagesPerSecond = 10)
        {
            _broker = new DualQueueBroker(config);
            _queueType = queueType;
            _messagesPerSecond = messagesPerSecond;
            _cts = new CancellationTokenSource();
        }

        public async Task StartAsync()
        {
            await _broker.ConnectAsync();
            _isRunning = true;

            Console.WriteLine($"[HIS-{_queueType}] Historical consumer started. Processing COLD queue at {_messagesPerSecond} msg/s...");

            _ = Task.Run(async () => await ConsumeLoopAsync(_cts.Token));
        }

        private async Task ConsumeLoopAsync(CancellationToken cancellationToken)
        {
            int processedCount = 0;
            var stopwatch = Stopwatch.StartNew();
            int delayMs = 1000 / _messagesPerSecond;

            while (!cancellationToken.IsCancellationRequested && _isRunning)
            {
                try
                {
                    // Consume ONE message at a time from COLD queue
                    var message = await _broker.ConsumeOldAsync<SensorMessage>(_queueType, cancellationToken);

                    if (message != null)
                    {
                        await ProcessHistoricalMessageAsync(message);
                        processedCount++;

                        if (processedCount % 50 == 0)
                        {
                            var stats = await _broker.GetQueueStatsAsync(_queueType);
                            Console.WriteLine($"[HIS-{_queueType}] Processed: {processedCount} | Remaining in COLD: {stats.ColdQueueMessageCount}");
                        }

                        // Rate limiting - control consumption speed
                        await Task.Delay(delayMs, cancellationToken);
                    }
                    else
                    {
                        // No messages, wait longer
                        await Task.Delay(1000, cancellationToken);
                    }
                }
                catch (Exception ex)
                {
                    Console.WriteLine($"[HIS-{_queueType}] Error: {ex.Message}");
                    await Task.Delay(1000, cancellationToken);
                }
            }

            Console.WriteLine($"[HIS-{_queueType}] Consumer stopped. Total processed: {processedCount} in {stopwatch.Elapsed.TotalSeconds:F2}s");
        }

        private async Task ProcessHistoricalMessageAsync(MessageEnvelope<SensorMessage> envelope)
        {
            // Slower processing - simulate database write, analytics, etc.
            var age = DateTime.UtcNow - envelope.Timestamp;
            // Console.WriteLine($"[HIS] {envelope.Payload.SensorId} | Temp: {envelope.Payload.Temperature:F2}°C | Age: {age.TotalSeconds:F2}s");

            // Simulate heavier processing
            await Task.Delay(10);
        }

        public void Stop()
        {
            _isRunning = false;
            _cts.Cancel();
            _broker.Dispose();
        }
    }
}
