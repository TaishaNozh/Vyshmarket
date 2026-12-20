using System.Text;
using RabbitMQ.Client;

// Названия очередей
public static class Queues
{
    public const string PaymentTasks = "payment-tasks";     // Orders => Payments: оплатить заказ
    public const string PaymentResults = "payment-results"; // Payments => Orders: результат оплаты
}

// Сообщения между сервисами
public sealed record PaymentTask(Guid OrderId, string UserId, decimal Amount);
public sealed record PaymentResult(Guid OrderId, bool Success, string? Reason);

// Работа с RabbitMQ
public static class Rabbit
{
    // Подключиться к RabbitMQ. Если брокер ещё не запущен — пробуем снова каждые 3 секунды
    public static async Task<IChannel> ConnectAsync(IConfiguration config, CancellationToken ct)
    {
        while (true)
        {
            try
            {
                var factory = new ConnectionFactory { HostName = config["RabbitHost"] ?? "localhost" };
                var connection = await factory.CreateConnectionAsync(ct);

                // Подтверждения публикации: брокер сообщает, что принял сообщение
                var channel = await connection.CreateChannelAsync(
                    new CreateChannelOptions(publisherConfirmationsEnabled: true, publisherConfirmationTrackingEnabled: true),
                    ct);

                // durable — очереди не пропадут при перезапуске брокера
                await channel.QueueDeclareAsync(Queues.PaymentTasks, durable: true, exclusive: false, autoDelete: false,
                    cancellationToken: ct);
                await channel.QueueDeclareAsync(Queues.PaymentResults, durable: true, exclusive: false, autoDelete: false,
                    cancellationToken: ct);

                return channel;
            }
            catch (Exception) when (!ct.IsCancellationRequested)
            {
                await Task.Delay(3000, ct);
            }
        }
    }

    // Отправить сообщение. Метод завершается, только когда брокер подтвердил приём
    public static async Task PublishAsync(IChannel channel, string queue, Guid messageId, string payload, CancellationToken ct)
    {
        // Persistent — сообщение сохраняется на диск брокера
        var properties = new BasicProperties { Persistent = true, MessageId = messageId.ToString() };

        await channel.BasicPublishAsync(
            exchange: "",
            routingKey: queue,
            mandatory: false,
            basicProperties: properties,
            body: Encoding.UTF8.GetBytes(payload),
            cancellationToken: ct);
    }
}
