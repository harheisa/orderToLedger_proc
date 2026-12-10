using Microsoft.EntityFrameworkCore;
using OutboxRelay.Api.Data;
using OutboxRelay.Api.Webhooks;
using OutboxRelay.Api.Outbox;
using System.Net;
using System.Text;

var builder = WebApplication.CreateBuilder(args);

var connectionString = builder.Configuration.GetConnectionString("Default")
    ?? throw new InvalidOperationException("Set ConnectionStrings:Default via dotnet user-secrets or env var.");

builder.Services.AddDbContext<AppDbContext>(opt => opt.UseNpgsql(connectionString));
builder.Services.AddSingleton<OutboxDispatcher>();
builder.Services.AddHostedService(sp => sp.GetRequiredService<OutboxDispatcher>());
builder.Services.AddHttpClient<IOutboxSink, HttpOutboxSink>(client =>
{
    client.Timeout = TimeSpan.FromSeconds(5);
});


var app = builder.Build();

app.MapPost("/webhooks/{source}", IngestWebhook.Handle);

app.MapDeliveryEndpoints();

app.MapPost("/mock-ledger", async (HttpRequest req, ILoggerFactory loggers) =>
{
    var log = loggers.CreateLogger("MockLedger");
    using var reader = new StreamReader(req.Body);
    var body = await reader.ReadToEndAsync();

    var failStatus = req.Query["failStatus"].ToString();
    if (int.TryParse(failStatus, out var code) && code is >= 400 and <= 599)
    {
        log.LogWarning("Mock ledger rejecting voucher with {Status}: {Body}", code, body);
        return Results.Problem($"Simulated ledger {code}", statusCode: code);
    }

    log.LogInformation("Mock ledger booked voucher: {Body}", body);
    return Results.Ok(new { booked = true });
});

app.MapGet("/", async (AppDbContext db, CancellationToken ct) =>
{
    var rows = await db.OutboxMessages
        .AsNoTracking()
        .OrderByDescending(x => x.NextAttemptAt)
        .Take(50)
        .ToListAsync(ct);

    var sb = new StringBuilder();
    sb.Append("""
        <!doctype html>
        <html lang="en">
        <head>
          <meta charset="utf-8">
          <title>OutboxRelay — Deliveries</title>
          <style>
            body { font-family: system-ui, sans-serif; margin: 2rem; color: #111; }
            table { border-collapse: collapse; width: 100%; }
            th, td { border: 1px solid #ddd; padding: 0.5rem; text-align: left; vertical-align: top; }
            th { background: #f5f5f5; }
            code { font-size: 0.9em; }
          </style>
        </head>
        <body>
          <h1>Outbox deliveries</h1>
          <table>
            <thead>
              <tr><th>Status</th><th>Event</th><th>Attempts</th><th>Last error</th><th>Payload</th><th>Action</th></tr>
            </thead>
            <tbody>
        """);

    foreach (var row in rows)
    {
        var action = row.Status == "Dead"
            ? $"""<button onclick="retry('{row.Id}')">Retry</button>"""
            : "";

        sb.Append($"""
              <tr>
                <td>{WebUtility.HtmlEncode(row.Status)}</td>
                <td>{WebUtility.HtmlEncode(row.EventType)}</td>
                <td>{row.Attempts}</td>
                <td>{WebUtility.HtmlEncode(row.LastError ?? "")}</td>
                <td><code>{WebUtility.HtmlEncode(row.PayloadJson)}</code></td>
                <td>{action}</td>
              </tr>
        """);
    }

    sb.Append("""
            </tbody>
          </table>
          <script>
            async function retry(id) {
              const res = await fetch(`/deliveries/${id}/retry`, { method: 'POST' });
              if (res.ok) location.reload();
              else alert(`Retry failed (${res.status})`);
            }
          </script>
        </body>
        </html>
        """);

    return Results.Content(sb.ToString(), "text/html; charset=utf-8");
});

app.Run();

public partial class Program;
