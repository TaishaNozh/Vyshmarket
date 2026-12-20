using System.Text.Json;
using Microsoft.EntityFrameworkCore;

// Заказ
public sealed class Order
{
    public Guid Id { get; set; }
    public string UserId { get; set; } = "";
    public decimal Amount { get; set; }
    public string Description { get; set; } = "";
    public string Status { get; set; } = OrderStatus.New;
    public DateTime CreatedAt { get; set; }
}

// Статусы заказа
public static class OrderStatus
{
    public const string New = "NEW";             // заказ создан, ждёт оплаты
    public const string Finished = "FINISHED";   // оплачен
    public const string Cancelled = "CANCELLED"; // оплата не прошла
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

// База данных Orders
public sealed class OrdersDb(DbContextOptions<OrdersDb> options) : DbContext(options)
{
    public DbSet<Order> Orders => Set<Order>();
    public DbSet<OutboxMessage> Outbox => Set<OutboxMessage>();
}
