using System.Text.Json;
using Microsoft.EntityFrameworkCore;

// Inbox: раз в секунду обрабатывает новые задачи из Inbox
// Каждая задача обрабатывается в ОДНОЙ транзакции:
//   1 отметить задачу обработанной (если её уже обработали — выходим)
//   2 списать деньги
//   3 записать результат в Outbox
// Если что-то упадёт посередине — откатится всё сразу, и задача обработается заново
// Так деньги за заказ списываются только один раз (exactly once)
public sealed class InboxProcessor(IDbContextFactory<PaymentsDb> dbs, ILogger<InboxProcessor> logger) : BackgroundService
{
    protected override async Task ExecuteAsync(CancellationToken ct)
    {
        while (!ct.IsCancellationRequested)
        {
            try
            {
                List<InboxMessage> messages;
                await using (var db = await dbs.CreateDbContextAsync(ct))
                    messages = await db.Inbox.Where(m => m.ProcessedAt == null).OrderBy(m => m.ReceivedAt).ToListAsync(ct);

                foreach (var message in messages)
                    await PayAsync(JsonSerializer.Deserialize<PaymentTask>(message.Payload)!, ct);
            }
            catch (Exception e) when (!ct.IsCancellationRequested)
            {
                logger.LogWarning("Ошибка оплаты: {Error}", e.Message);
            }

            await Task.Delay(1000, ct);
        }
    }

    private async Task PayAsync(PaymentTask task, CancellationToken ct)
    {
        await using var db = await dbs.CreateDbContextAsync(ct);
        await using var transaction = await db.Database.BeginTransactionAsync(ct);

        // 1 Отметить задачу обработанной. 0 строк — её уже обработали, второй раз не списываем
        DateTime? now = DateTime.UtcNow;
        var marked = await db.Inbox
            .Where(m => m.Id == task.OrderId && m.ProcessedAt == null)
            .ExecuteUpdateAsync(s => s.SetProperty(m => m.ProcessedAt, now), ct);
        if (marked == 0)
            return;

        // 2 Списать деньги одной командой: «уменьшить баланс, если денег хватает» (Compare and Swap)
        // Проверка и списание происходят разом, поэтому параллельные операции не ломают баланс
        PaymentResult result;
        if (!await db.Accounts.AnyAsync(a => a.UserId == task.UserId, ct))
        {
            result = new PaymentResult(task.OrderId, false, "Счёт не найден");
        }
        else
        {
            var paid = await db.Accounts
                .Where(a => a.UserId == task.UserId && a.Balance >= task.Amount)
                .ExecuteUpdateAsync(s => s.SetProperty(a => a.Balance, a => a.Balance - task.Amount), ct);

            result = paid == 1
                ? new PaymentResult(task.OrderId, true, null)
                : new PaymentResult(task.OrderId, false, "Недостаточно средств");
        }

        // 3 Результат — в Outbox, его отправит OutboxPublisher
        db.Outbox.Add(OutboxMessage.Create(Queues.PaymentResults, task.OrderId, result));
        await db.SaveChangesAsync(ct);

        await transaction.CommitAsync(ct);
        logger.LogInformation("Заказ {Id}: {Result}", task.OrderId, result.Success ? "оплачен" : result.Reason);
    }
}
