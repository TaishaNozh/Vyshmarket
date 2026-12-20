using System.ComponentModel.DataAnnotations;
using System.Text.Json;
using Microsoft.EntityFrameworkCore;

// Счёт. У пользователя только один счёт, поэтому ключ — UserId
public sealed class Account
{
    [Key]
    public string UserId { get; set; } = "";
    public decimal Balance { get; set; }
}

// Inbox — полученные задачи на оплату. Ключ — id заказа, поэтому дубль сюда не попадёт
public sealed class InboxMessage
{
    public Guid Id { get; set; }               // = id заказа
    public string Payload { get; set; } = "";
    public DateTime ReceivedAt { get; set; }
    public DateTime? ProcessedAt { get; set; } // null — ещё не обработано
}

// Outbox — сообщения, которые нужно отправить в RabbitMQ
public sealed class OutboxMessage
{
    public Guid Id { get; set; }          // = id заказа
    public string Queue { get; set; } = "";
    public string Payload { get; set; } = "";
    public DateTime CreatedAt { get; set; }
    public DateTime? SentAt { get; set; } // null — ещё не отправлено

    public static OutboxMessage Create(string queue, Guid id, object message) => new()
    {
        Id = id,
        Queue = queue,
        Payload = JsonSerializer.Serialize(message),
        CreatedAt = DateTime.UtcNow
    };
}

// База данных Payments
public sealed class PaymentsDb(DbContextOptions<PaymentsDb> options) : DbContext(options)
{
    public DbSet<Account> Accounts => Set<Account>();
    public DbSet<InboxMessage> Inbox => Set<InboxMessage>();
    public DbSet<OutboxMessage> Outbox => Set<OutboxMessage>();
}
