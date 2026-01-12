using RabbitMQ;
using System;
using System.Collections.Generic;
using System.Linq;
using System.Text;
using System.Threading.Tasks;

namespace Publisher
{
    public class SensorPublisher
    {
        private readonly DualQueueBroker _broker;
        private readonly CancellationTokenSource _cts;
        private bool _isRunning;

        public SensorPublisher(DualQueueConfig config)
        {
            _broker = new DualQueueBroker(config);
            _cts = new CancellationTokenSource();
        }

        public async Task StartAsync()
        {
            await _broker.ConnectAsync();
            _isRunning = true;

            Console.WriteLine("Publisher started. Publishing 2 messages/second...");

            _ = Task.Run(async () => await PublishLoopAsync(_cts.Token));
        }

        private async Task PublishLoopAsync(CancellationToken cancellationToken)
        {
            int messageCounter = 0;
            var random = new Random();

            while (!cancellationToken.IsCancellationRequested && _isRunning)
            {
                try
                {
                    // Publish to Data Center
                    var dcMessage = new SensorMessage
                    {
                        SensorId = $"DC-SENSOR-{messageCounter}",
                        Temperature = 20 + random.NextDouble() * 10,
                        Pressure = 1000 + random.NextDouble() * 100,
                        ReadingTime = DateTime.UtcNow,
                        DataSize = random.Next(100, 1000)
                    };

                    bool dcSuccess = await _broker.PublishAsync(dcMessage, QueueType.DataCenter);

                    if (!dcSuccess)
                    {
                        Console.WriteLine($"[REJECTED] Data Center queue full or error. Stopping publisher.");
                        _isRunning = false;
                        break;
                    }

                    // Publish to Offshore
                    var offshoreMessage = new SensorMessage
                    {
                        SensorId = $"OFFSHORE-SENSOR-{messageCounter}",
                        Temperature = 15 + random.NextDouble() * 15,
                        Pressure = 950 + random.NextDouble() * 150,
                        ReadingTime = DateTime.UtcNow,
                        DataSize = random.Next(100, 1000)
                    };

                    bool offshoreSuccess = await _broker.PublishAsync(offshoreMessage, QueueType.Offshore);

                    if (!offshoreSuccess)
                    {
                        Console.WriteLine($"[REJECTED] Offshore queue full or error. Stopping publisher.");
                        _isRunning = false;
                        break;
                    }

                    messageCounter++;

                    if (messageCounter % 100 == 0)
                    {
                        var stats = await _broker.GetQueueStatsAsync(QueueType.DataCenter);
                        
                        Console.WriteLine($"[STATS] Published: {messageCounter} | DC Hot: {stats.HotQueueMessageCount} | DC Cold: {stats.ColdQueueMessageCount}");
                    }

                    // Wait 500ms to publish 2 messages per second
                    await Task.Delay(500, cancellationToken);
                }
                catch (Exception ex)
                {
                    Console.WriteLine($"[ERROR] Publisher error: {ex.Message}");
                    await Task.Delay(1000, cancellationToken);
                }
            }

            Console.WriteLine("Publisher stopped.");
        }

        public void Stop()
        {
            _isRunning = false;
            _cts.Cancel();
            _broker.Dispose();
        }
    }
}
