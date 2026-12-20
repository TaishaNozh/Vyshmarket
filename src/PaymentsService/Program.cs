using Microsoft.AspNetCore.Mvc;
using Microsoft.EntityFrameworkCore;

// Payments Service: создать счёт, пополнить, посмотреть баланс
var builder = WebApplication.CreateBuilder(args);

builder.Services.AddDbContextFactory<PaymentsDb>(options =>
    options.UseNpgsql(builder.Configuration.GetConnectionString("Db")));

// Фоновые задачи: приём задач в Inbox, оплата, отправка Outbox
builder.Services.AddHostedService<PaymentTasksConsumer>();
builder.Services.AddHostedService<InboxProcessor>();
builder.Services.AddHostedService<OutboxPublisher>();

var app = builder.Build();

// Создать таблицы при первом запуске
await using (var db = await app.Services.GetRequiredService<IDbContextFactory<PaymentsDb>>().CreateDbContextAsync())
    await db.Database.EnsureCreatedAsync();

// Создать счёт
app.MapPost("/accounts", async ([FromHeader(Name = "X-User-Id")] string userId, IDbContextFactory<PaymentsDb> dbs) =>
{
    await using var db = await dbs.CreateDbContextAsync();
    if (await db.Accounts.AnyAsync(a => a.UserId == userId))
        return Results.Conflict(new ErrorResponse("Счёт уже существует"));

    var account = new Account { UserId = userId, Balance = 0 };
    db.Accounts.Add(account);
    await db.SaveChangesAsync();

    return Results.Ok(account);
});

// Пополнить счёт
app.MapPost("/accounts/top-up", async ([FromHeader(Name = "X-User-Id")] string userId, TopUpRequest request, IDbContextFactory<PaymentsDb> dbs) =>
{
    if (request.Amount <= 0)
        return Results.BadRequest(new ErrorResponse("Сумма должна быть больше 0"));

    // Одна команда «баланс = баланс + сумма» — параллельные пополнения не теряются
    await using var db = await dbs.CreateDbContextAsync();
    var updated = await db.Accounts
        .Where(a => a.UserId == userId)
        .ExecuteUpdateAsync(s => s.SetProperty(a => a.Balance, a => a.Balance + request.Amount));

    if (updated == 0)
        return Results.NotFound(new ErrorResponse("Счёт не найден"));

    return Results.Ok(await db.Accounts.FirstAsync(a => a.UserId == userId));
});

// Баланс
app.MapGet("/accounts/balance", async ([FromHeader(Name = "X-User-Id")] string userId, IDbContextFactory<PaymentsDb> dbs) =>
{
    await using var db = await dbs.CreateDbContextAsync();
    var account = await db.Accounts.FirstOrDefaultAsync(a => a.UserId == userId);

    return account is null ? Results.NotFound(new ErrorResponse("Счёт не найден")) : Results.Ok(account);
});

app.Run();

public sealed record TopUpRequest(decimal Amount);
public sealed record ErrorResponse(string Error);
