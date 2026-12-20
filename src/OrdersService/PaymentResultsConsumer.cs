using System.Text.Json;
using Microsoft.EntityFrameworkCore;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;

// Получает результаты оплаты и обновляет статус заказа
// Меняем статус только у заказа в статусе NEW — повторное сообщение ничего не изменит, поэтому Inbox здесь не нужен
public sealed class PaymentResultsConsumer(IDbContextFactory<OrdersDb> dbs, IConfiguration config, ILogger<PaymentResultsConsumer> logger)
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
                var result = JsonSerializer.Deserialize<PaymentResult>(ea.Body.Span)!;
                var status = result.Success ? OrderStatus.Finished : OrderStatus.Cancelled;

                await using var db = await dbs.CreateDbContextAsync();
                await db.Orders
                    .Where(o => o.Id == result.OrderId && o.Status == OrderStatus.New)
                    .ExecuteUpdateAsync(s => s.SetProperty(o => o.Status, status));

                logger.LogInformation("Заказ {Id}: {Status}", result.OrderId, status);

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

        await channel.BasicConsumeAsync(Queues.PaymentResults, autoAck: false, consumer: consumer, cancellationToken: ct);
    }
}
