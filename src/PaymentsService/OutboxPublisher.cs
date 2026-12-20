using Microsoft.EntityFrameworkCore;

// Outbox: раз в секунду отправляет в RabbitMQ сообщения, которые ещё не отправлены
// Сообщение помечается отправленным только после подтверждения брокера
// Если сервис упадёт раньше — сообщение отправится ещё раз (at-least-once)
public sealed class OutboxPublisher(IDbContextFactory<PaymentsDb> dbs, IConfiguration config, ILogger<OutboxPublisher> logger)
    : BackgroundService
{
    protected override async Task ExecuteAsync(CancellationToken ct)
    {
        var channel = await Rabbit.ConnectAsync(config, ct);

        while (!ct.IsCancellationRequested)
        {
            try
            {
                await using var db = await dbs.CreateDbContextAsync(ct);
                var messages = await db.Outbox.Where(m => m.SentAt == null).OrderBy(m => m.CreatedAt).ToListAsync(ct);

                foreach (var message in messages)
                {
                    await Rabbit.PublishAsync(channel, message.Queue, message.Id, message.Payload, ct);
                    message.SentAt = DateTime.UtcNow;
                    await db.SaveChangesAsync(ct);
                    logger.LogInformation("Отправлено в {Queue}: заказ {Id}", message.Queue, message.Id);
                }
            }
            catch (Exception e) when (!ct.IsCancellationRequested)
            {
                logger.LogWarning("Ошибка отправки: {Error}", e.Message);
            }

            await Task.Delay(1000, ct);
        }
    }
}
