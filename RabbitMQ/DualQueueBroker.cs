using RabbitMQ.Client;
using System;
using System.Collections.Generic;
using System.Linq;
using System.Text;
using System.Text.Json;
using System.Threading.Tasks;

namespace RabbitMQ
{
    public class DualQueueBroker : IDisposable
    {
        private readonly DualQueueConfig _config;
        private IConnection _connection;
        private IChannel _channel;
        private bool _isConnected;
        private readonly object _lock = new object();

        // Queue names
        private const string HotQueueDC = "hot.datacenter";
        private const string ColdQueueDC = "cold.datacenter";
        private const string HotQueueOffshore = "hot.offshore";
        private const string ColdQueueOffshore = "cold.offshore";

        // Exchange names
        private const string DlxDC = "dlx.datacenter";
        private const string DlxOffshore = "dlx.offshore";

        public DualQueueBroker(DualQueueConfig config)
        {
            _config = config ?? throw new ArgumentNullException(nameof(config));
        }

        public async Task ConnectAsync()
        {
            if (_isConnected) return;

            var factory = new ConnectionFactory
            {
                HostName = _config.HostName,
                Port = _config.Port,
                UserName = _config.UserName,
                Password = _config.Password,
                VirtualHost = _config.VirtualHost,
                AutomaticRecoveryEnabled = true,
                NetworkRecoveryInterval = TimeSpan.FromSeconds(10)
            };

            _connection = await factory.CreateConnectionAsync();
            _channel = await _connection.CreateChannelAsync();

            await SetupQueuesAsync();

            _isConnected = true;
        }

        private async Task SetupQueuesAsync()
        {
            // Setup Data Center queues
            await SetupQueuePairAsync(HotQueueDC, ColdQueueDC, DlxDC);

            // Setup Offshore queues
            await SetupQueuePairAsync(HotQueueOffshore, ColdQueueOffshore, DlxOffshore);
        }

        private async Task SetupQueuePairAsync(string hotQueue, string coldQueue, string dlxExchange)
        {
            // Declare Dead Letter Exchange
            await _channel.ExchangeDeclareAsync(
                exchange: dlxExchange,
                type: ExchangeType.Direct,
                durable: true,
                autoDelete: false
            );

            // Declare COLD queue (durable, no TTL, max-length with reject-publish)
            var coldArgs = new Dictionary<string, object>
            {
                { "x-max-length-bytes", _config.ColdQueueMaxSizeBytes },
                { "x-overflow", "reject-publish" }
            };

            await _channel.QueueDeclareAsync(
                queue: coldQueue,
                durable: true,
                exclusive: false,
                autoDelete: false,
                arguments: coldArgs
            );

            // Bind COLD queue to DLX
            await _channel.QueueBindAsync(
                queue: coldQueue,
                exchange: dlxExchange,
                routingKey: coldQueue
            );

            // Declare HOT queue (with TTL and DLX)
            var hotArgs = new Dictionary<string, object>
            {
                { "x-message-ttl", _config.HotQueueTTL },
                { "x-dead-letter-exchange", dlxExchange },
                { "x-dead-letter-routing-key", coldQueue }
            };

            await _channel.QueueDeclareAsync(
                queue: hotQueue,
                durable: false,
                exclusive: false,
                autoDelete: false,
                arguments: hotArgs
            );

            // Set QoS for consumers
            await _channel.BasicQosAsync(0, _config.PrefetchCount, false);
        }

        public async Task<bool> PublishAsync<T>(T message, QueueType queueType)
        {
            if (!_isConnected)
                throw new InvalidOperationException("Not connected. Call ConnectAsync first.");

            var envelope = new MessageEnvelope<T>
            {
                QueueType = queueType,
                Payload = message
            };

            var json = JsonSerializer.Serialize(envelope);
            var body = Encoding.UTF8.GetBytes(json);

            var queueName = GetHotQueueName(queueType);

            var properties = new BasicProperties
            {
                Persistent = false, // Hot queue doesn't need persistence
                MessageId = envelope.MessageId,
                Timestamp = new AmqpTimestamp(DateTimeOffset.UtcNow.ToUnixTimeSeconds()),
                ContentType = "application/json"
            };

            try
            {
                await _channel.BasicPublishAsync(
                    exchange: string.Empty,
                    routingKey: queueName,
                    mandatory: true, // Ensure we get notified if message can't be routed
                    basicProperties: properties,
                    body: body
                );

                // Wait for publisher confirmation
                return true;
            }
            catch (Exception ex)
            {
                Console.WriteLine($"Publish failed: {ex.Message}");
                return false;
            }
        }

        public async Task<bool> PublishOldAsync<T>(T message, QueueType queueType)
        {
            if (!_isConnected)
                throw new InvalidOperationException("Not connected. Call ConnectAsync first.");

            var envelope = new MessageEnvelope<T>
            {
                QueueType = queueType,
                Payload = message
            };

            var json = JsonSerializer.Serialize(envelope);
            var body = Encoding.UTF8.GetBytes(json);

            var queueName = GetColdQueueName(queueType);

            var properties = new BasicProperties
            {
                Persistent = true, // Cold queue messages are durable
                MessageId = envelope.MessageId,
                Timestamp = new AmqpTimestamp(DateTimeOffset.UtcNow.ToUnixTimeSeconds()),
                ContentType = "application/json",
                DeliveryMode = DeliveryModes.Persistent
            };

            try
            {
                await _channel.BasicPublishAsync(
                    exchange: string.Empty,
                    routingKey: queueName,
                    mandatory: true,
                    basicProperties: properties,
                    body: body
                );

                return true;
            }
            catch (Exception ex)
            {
                Console.WriteLine($"Publish to COLD queue failed: {ex.Message}");
                return false;
            }
        }
        public async Task<MessageEnvelope<T>?> ConsumeNewAsync<T>(QueueType queueType, CancellationToken cancellationToken = default)
        {
            if (!_isConnected)
                throw new InvalidOperationException("Not connected. Call ConnectAsync first.");

            var queueName = GetHotQueueName(queueType);

            var result = await _channel.BasicGetAsync(queueName, false);

            if (result == null)
                return null;

            try
            {
                var json = Encoding.UTF8.GetString(result.Body.ToArray());
                var envelope = JsonSerializer.Deserialize<MessageEnvelope<T>>(json);

                // Acknowledge the message (exactly-once processing)
                await _channel.BasicAckAsync(result.DeliveryTag, false);

                return envelope;
            }
            catch (Exception ex)
            {
                Console.WriteLine($"Error processing message: {ex.Message}");
                // Reject and don't requeue (message will go to DLX/COLD if still valid)
                await _channel.BasicNackAsync(result.DeliveryTag, false, false);
                return null;
            }
        }

        public async Task<MessageEnvelope<T>?> ConsumeOldAsync<T>(QueueType queueType, CancellationToken cancellationToken = default)
        {
            if (!_isConnected)
                throw new InvalidOperationException("Not connected. Call ConnectAsync first.");

            var queueName = GetColdQueueName(queueType);

            var result = await _channel.BasicGetAsync(queueName, false);

            if (result == null)
                return null;

            try
            {
                var json = Encoding.UTF8.GetString(result.Body.ToArray());
                var envelope = JsonSerializer.Deserialize<MessageEnvelope<T>>(json);

                // Acknowledge the message (exactly-once processing)
                await _channel.BasicAckAsync(result.DeliveryTag, false);

                return envelope;
            }
            catch (Exception ex)
            {
                Console.WriteLine($"Error processing message: {ex.Message}");
                // Reject and don't requeue
                await _channel.BasicNackAsync(result.DeliveryTag, false, false);
                return null;
            }
        }

        public async Task<int> ConsumeAllNewAsync<T>(QueueType queueType, Func<MessageEnvelope<T>, Task> processor, CancellationToken cancellationToken = default)
        {
            if (!_isConnected)
                throw new InvalidOperationException("Not connected. Call ConnectAsync first.");

            int processedCount = 0;

            while (!cancellationToken.IsCancellationRequested)
            {
                var message = await ConsumeNewAsync<T>(queueType, cancellationToken);

                if (message == null)
                    break; // No more messages

                await processor(message);
                processedCount++;
            }

            return processedCount;
        }

        public async Task<QueueStats> GetQueueStatsAsync(QueueType queueType)
        {
            if (!_isConnected)
                throw new InvalidOperationException("Not connected. Call ConnectAsync first.");

            var hotQueue = GetHotQueueName(queueType);
            var coldQueue = GetColdQueueName(queueType);

            var hotStats = await _channel.QueueDeclarePassiveAsync(hotQueue);
            var coldStats = await _channel.QueueDeclarePassiveAsync(coldQueue);

            return new QueueStats
            {
                QueueType = queueType,
                HotQueueMessageCount = hotStats.MessageCount,
                ColdQueueMessageCount = coldStats.MessageCount,
                HotQueueConsumerCount = hotStats.ConsumerCount,
                ColdQueueConsumerCount = coldStats.ConsumerCount
            };
        }

        private string GetHotQueueName(QueueType queueType)
        {
            return queueType == QueueType.DataCenter ? HotQueueDC : HotQueueOffshore;
        }

        private string GetColdQueueName(QueueType queueType)
        {
            return queueType == QueueType.DataCenter ? ColdQueueDC : ColdQueueOffshore;
        }

        public void Dispose()
        {
            _channel?.Dispose();
            _connection?.Dispose();
            _isConnected = false;
        }
    }
}
