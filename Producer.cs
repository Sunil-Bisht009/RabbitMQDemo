using System.Text;
using RabbitMQ.Client;

namespace RabbitMQDemo;

public class Producer : IAsyncDisposable
{
    private readonly IConnection _connection;
    private readonly IChannel _channel;

    private Producer(IConnection connection, IChannel channel)
    {
        _connection = connection;
        _channel = channel;
    }

    public static async Task<Producer> CreateAsync(RabbitMQConfig config)
    {
        var factory = new ConnectionFactory
        {
            HostName = config.Host,
            Port = config.Port,
            UserName = config.Username,
            Password = config.Password,
            VirtualHost = config.VirtualHost
        };

        var connection = await factory.CreateConnectionAsync();
        var channel = await connection.CreateChannelAsync();

        return new Producer(connection, channel);
    }

    public async Task DeclareQueueAsync(string queueName)
    {
        await _channel.QueueDeclareAsync(
            queue: queueName,
            durable: true,
            exclusive: false,
            autoDelete: false,
            arguments: null);
    }

    public async Task PublishAsync(string queueName, string message)
    {
        var body = Encoding.UTF8.GetBytes(message);

        var props = new BasicProperties
        {
            Persistent = true
        };

        await _channel.BasicPublishAsync(
            exchange: string.Empty,
            routingKey: queueName,
            mandatory: false,
            basicProperties: props,
            body: body);

        Console.WriteLine($"[Producer] Sent: {message}");
    }

    public async ValueTask DisposeAsync()
    {
        await _channel.DisposeAsync();
        await _connection.DisposeAsync();
    }
}
