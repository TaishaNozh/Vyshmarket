using System.Text;
using System.Text.Json;
using Microsoft.EntityFrameworkCore;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;

// Inbox: получает задачи на оплату и сохраняет их в таблицу Inbox
// Если задача для этого заказа уже есть — это дубль, пропускаем
public sealed class PaymentTasksConsumer(IDbContextFactory<PaymentsDb> dbs, IConfiguration config, ILogger<PaymentTasksConsumer> logger)
    : BackgroundService
{
    protected override async Task ExecuteAsync(CancellationToken ct)
    {
        var channel = await Rabbit.ConnectAsync(config, ct);
        await channel.BasicQosAsync(0, 1, false, ct); // по одному сообщению за раз

        var consumer = new AsyncEventingBasicConsumer(channel);
        consumer.ReceivedAsync += async (_, ea) =>
        {
            try
            {
                var payload = Encoding.UTF8.GetString(ea.Body.Span);
                var task = JsonSerializer.Deserialize<PaymentTask>(payload)!;

                await using var db = await dbs.CreateDbContextAsync();
                if (await db.Inbox.AnyAsync(m => m.Id == task.OrderId))
                {
                    logger.LogInformation("Заказ {Id}: дубль, пропускаем", task.OrderId);
                }
                else
                {
                    db.Inbox.Add(new InboxMessage { Id = task.OrderId, Payload = payload, ReceivedAt = DateTime.UtcNow });
                    await db.SaveChangesAsync();
                    logger.LogInformation("Заказ {Id}: задача сохранена в Inbox", task.OrderId);
                }

                // Подтверждаем брокеру только после записи в БД
                await channel.BasicAckAsync(ea.DeliveryTag, multiple: false);
            }
            catch (Exception e)
            {
                // Не получилось — вернуть сообщение в очередь, оно придёт снова
                logger.LogWarning("Ошибка обработки: {Error}", e.Message);
                await channel.BasicNackAsync(ea.DeliveryTag, multiple: false, requeue: true);
            }
        };

        await channel.BasicConsumeAsync(Queues.PaymentTasks, autoAck: false, consumer: consumer, cancellationToken: ct);
    }
}
