using Microsoft.AspNetCore.Mvc;
using Microsoft.EntityFrameworkCore;

// Orders Service: создать заказ, список заказов, статус заказа
var builder = WebApplication.CreateBuilder(args);

builder.Services.AddDbContextFactory<OrdersDb>(options =>
    options.UseNpgsql(builder.Configuration.GetConnectionString("Db")));

// Фоновые задачи: отправка Outbox и приём результатов оплаты
builder.Services.AddHostedService<OutboxPublisher>();
builder.Services.AddHostedService<PaymentResultsConsumer>();

var app = builder.Build();

// Создать таблицы при первом запуске
await using (var db = await app.Services.GetRequiredService<IDbContextFactory<OrdersDb>>().CreateDbContextAsync())
    await db.Database.EnsureCreatedAsync();

// Создать заказ
app.MapPost("/orders", async ([FromHeader(Name = "X-User-Id")] string userId, CreateOrderRequest request, IDbContextFactory<OrdersDb> dbs) =>
{
    if (request.Amount <= 0)
        return Results.BadRequest(new ErrorResponse("Сумма должна быть больше 0"));

    var order = new Order
    {
        Id = Guid.NewGuid(),
        UserId = userId,
        Amount = request.Amount,
        Description = request.Description ?? "",
        Status = OrderStatus.New,
        CreatedAt = DateTime.UtcNow
    };

    // Outbox: заказ и задача на оплату сохраняются вместе, одной транзакцией
    await using var db = await dbs.CreateDbContextAsync();
    db.Orders.Add(order);
    db.Outbox.Add(OutboxMessage.Create(Queues.PaymentTasks, order.Id, new PaymentTask(order.Id, userId, order.Amount)));
    await db.SaveChangesAsync();

    // Оплата пойдёт в фоне, поэтому сразу отвечаем 202 со статусом NEW
    return Results.Accepted($"/orders/{order.Id}", order);
});

// Список заказов
app.MapGet("/orders", async ([FromHeader(Name = "X-User-Id")] string userId, IDbContextFactory<OrdersDb> dbs) =>
{
    await using var db = await dbs.CreateDbContextAsync();
    return Results.Ok(await db.Orders.Where(o => o.UserId == userId).OrderBy(o => o.CreatedAt).ToListAsync());
});

// Статус заказа
app.MapGet("/orders/{id:guid}", async (Guid id, [FromHeader(Name = "X-User-Id")] string userId, IDbContextFactory<OrdersDb> dbs) =>
{
    await using var db = await dbs.CreateDbContextAsync();
    var order = await db.Orders.FirstOrDefaultAsync(o => o.Id == id && o.UserId == userId);

    return order is null ? Results.NotFound(new ErrorResponse("Заказ не найден")) : Results.Ok(order);
});

app.Run();

public sealed record CreateOrderRequest(decimal Amount, string? Description);
public sealed record ErrorResponse(string Error);
