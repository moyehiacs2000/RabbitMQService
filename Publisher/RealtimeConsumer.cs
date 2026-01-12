using RabbitMQ;
using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Linq;
using System.Text;
using System.Threading.Tasks;

namespace Publisher
{
    public class RealtimeConsumer
    {
        private readonly DualQueueBroker _broker;
        private readonly QueueType _queueType;
        private readonly CancellationTokenSource _cts;
        private bool _isRunning;

        public RealtimeConsumer(DualQueueConfig config, QueueType queueType)
        {
            _broker = new DualQueueBroker(config);
            _queueType = queueType;
            _cts = new CancellationTokenSource();
        }

        public async Task StartAsync()
        {
            await _broker.ConnectAsync();
            _isRunning = true;

            Console.WriteLine($"[RT-{_queueType}] Real-time consumer started. Processing HOT queue...");

            _ = Task.Run(async () => await ConsumeLoopAsync(_cts.Token));
        }

        private async Task ConsumeLoopAsync(CancellationToken cancellationToken)
        {
            int processedCount = 0;
            var stopwatch = Stopwatch.StartNew();

            while (!cancellationToken.IsCancellationRequested && _isRunning)
            {
                try
                {
                    // Consume all available messages from HOT queue
                    var consumed = await _broker.ConsumeAllNewAsync<SensorMessage>(
                        _queueType,
                        async (envelope) =>
                        {
                            // Process message (fast)
                            await ProcessRealtimeMessageAsync(envelope);
                            processedCount++;
                        },
                        cancellationToken
                    );

                    if (consumed > 0)
                    {
                        Console.WriteLine($"[RT-{_queueType}] Processed {consumed} real-time messages. Total: {processedCount}");
                    }

                    // Small delay to avoid busy-waiting
                    await Task.Delay(100, cancellationToken);
                }
                catch (Exception ex)
                {
                    Console.WriteLine($"[RT-{_queueType}] Error: {ex.Message}");
                    await Task.Delay(1000, cancellationToken);
                }
            }

            Console.WriteLine($"[RT-{_queueType}] Consumer stopped. Total processed: {processedCount} in {stopwatch.Elapsed.TotalSeconds:F2}s");
        }

        private async Task ProcessRealtimeMessageAsync(MessageEnvelope<SensorMessage> envelope)
        {
            // Fast processing - just log
            var age = DateTime.UtcNow - envelope.Timestamp;
            // Console.WriteLine($"[RT] {envelope.Payload.SensorId} | Temp: {envelope.Payload.Temperature:F2}°C | Age: {age.TotalMilliseconds:F0}ms");

            // Simulate minimal processing
            await Task.Delay(1);
        }

        public void Stop()
        {
            _isRunning = false;
            _cts.Cancel();
            _broker.Dispose();
        }
    }
}
