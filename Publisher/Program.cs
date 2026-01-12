
using Publisher;
using RabbitMQ;

Console.WriteLine("=== Dual-Queue Messaging System ===\n");
Console.WriteLine("Options:");
Console.WriteLine("1. Run as Publisher");
Console.WriteLine("2. Run as Real-Time Consumer (Data Center)");
Console.WriteLine("3. Run as Real-Time Consumer (Offshore)");
Console.WriteLine("4. Run as Historical Consumer (Data Center)");
Console.WriteLine("5. Run as Historical Consumer (Offshore)");
Console.WriteLine("6. Run ALL (Publisher + All Consumers)");
Console.Write("\nSelect option: ");

var option = Console.ReadLine();

var config = new DualQueueConfig
{
    HostName = "localhost",
    UserName = "guest",
    Password = "guest",
    HotQueueTTL = 5000, // 5 seconds
    ColdQueueMaxSizeBytes = 100L * 1024 * 1024 * 1024, // 100 GB
    PrefetchCount = 1
};

var cts = new CancellationTokenSource();
Console.CancelKeyPress += (s, e) =>
{
    e.Cancel = true;
    cts.Cancel();
    Console.WriteLine("\n\nShutting down...");
};

try
{
    switch (option)
    {
        case "1":
            await RunPublisherAsync(config, cts.Token);
            break;
        case "2":
            await RunRealtimeConsumerAsync(config, QueueType.DataCenter, cts.Token);
            break;
        case "3":
            await RunRealtimeConsumerAsync(config, QueueType.Offshore, cts.Token);
            break;
        case "4":
            await RunHistoricalConsumerAsync(config, QueueType.DataCenter, cts.Token);
            break;
        case "5":
            await RunHistoricalConsumerAsync(config, QueueType.Offshore, cts.Token);
            break;
        case "6":
            await RunAllAsync(config, cts.Token);
            break;
        default:
            Console.WriteLine("Invalid option");
            break;
    }
}
catch (Exception ex)
{
    Console.WriteLine($"Error: {ex.Message}");
}


static async Task RunPublisherAsync(DualQueueConfig config, CancellationToken cancellationToken)
{
    var publisher = new SensorPublisher(config);
    await publisher.StartAsync();

    await Task.Delay(Timeout.Infinite, cancellationToken);
    publisher.Stop();
}

static async Task RunRealtimeConsumerAsync(DualQueueConfig config, QueueType queueType, CancellationToken cancellationToken)
{
    var consumer = new RealtimeConsumer(config, queueType);
    await consumer.StartAsync();

    await Task.Delay(Timeout.Infinite, cancellationToken);
    consumer.Stop();
}

static async Task RunHistoricalConsumerAsync(DualQueueConfig config, QueueType queueType, CancellationToken cancellationToken)
{
    var consumer = new HistoricalConsumer(config, queueType, messagesPerSecond: 10);
    await consumer.StartAsync();

    await Task.Delay(Timeout.Infinite, cancellationToken);
    consumer.Stop();
}
static async Task RunAllAsync(DualQueueConfig config, CancellationToken cancellationToken)
{
    var publisher = new SensorPublisher(config);
    var rtDC = new RealtimeConsumer(config, QueueType.DataCenter);
    var rtOffshore = new RealtimeConsumer(config, QueueType.Offshore);
    var hisDC = new HistoricalConsumer(config, QueueType.DataCenter, 10);
    var hisOffshore = new HistoricalConsumer(config, QueueType.Offshore, 10);

    await publisher.StartAsync();
    await Task.Delay(1000); // Let publisher setup queues first

    await rtDC.StartAsync();
    await rtOffshore.StartAsync();
    await hisDC.StartAsync();
    await hisOffshore.StartAsync();

    Console.WriteLine("\nAll components running. Press Ctrl+C to stop.\n");

    await Task.Delay(Timeout.Infinite, cancellationToken);

    publisher.Stop();
    rtDC.Stop();
    rtOffshore.Stop();
    hisDC.Stop();
    hisOffshore.Stop();
}