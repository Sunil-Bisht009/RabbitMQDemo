using RabbitMQDemo;

const string QueueName = "demo-queue";

var config = new RabbitMQConfig
{
    Host = "localhost",
    Port = 5672,
    Username = "guest",
    Password = "guest"
};

var cts = new CancellationTokenSource();
Console.CancelKeyPress += (_, e) =>
{
    e.Cancel = true;
    cts.Cancel();
};

Console.WriteLine("RabbitMQ Demo");
Console.WriteLine("Select mode: [1] Producer  [2] Consumer  [3] Queue Poller");
var mode = Console.ReadLine()?.Trim();

if (mode == "1")
{
    await using var producer = await Producer.CreateAsync(config);
    await producer.DeclareQueueAsync(QueueName);

    Console.WriteLine("Enter messages to send (empty line to quit):");
    while (true)
    {
        var input = Console.ReadLine();
        if (string.IsNullOrWhiteSpace(input)) break;
        await producer.PublishAsync(QueueName, input);
    }
}
else if (mode == "2")
{
    await using var consumer = await Consumer.CreateAsync(config);
    await consumer.DeclareQueueAsync(QueueName);

    try
    {
        await consumer.StartConsumingAsync(QueueName, cts.Token);
    }
    catch (OperationCanceledException)
    {
        Console.WriteLine("\n[Consumer] Stopped.");
    }
}
else if (mode == "3")
{
    var poller = new QueuePollerService(config);
    await poller.RunAsync(cts.Token);
}
else
{
    Console.WriteLine("Invalid option.");
}
