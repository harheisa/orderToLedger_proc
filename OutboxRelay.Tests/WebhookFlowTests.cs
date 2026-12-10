using System.Net;
using System.Net.Http.Json;
using System.Security.Cryptography;
using System.Text;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Mvc.Testing;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Hosting;
using OutboxRelay.Api.Data;
using OutboxRelay.Api.Outbox;

[assembly: CollectionBehavior(DisableTestParallelization = true)]

namespace OutboxRelay.Tests;

public sealed class WebhookFlowTests : IClassFixture<WebhookApiFactory>, IAsyncLifetime
{
    private readonly WebhookApiFactory _factory;
    private readonly HttpClient _client;

    public WebhookFlowTests(WebhookApiFactory factory)
    {
        _factory = factory;
        _client = factory.CreateClient();
    }

    public async Task InitializeAsync() => await TestDatabase.ResetAsync(_factory.Services);

    public Task DisposeAsync() => Task.CompletedTask;

    [Fact]
    public async Task Duplicate_webhook_creates_only_one_outbox_row()
    {
        const string body = """{"orderId":42,"amountCents":1990,"currency":"EUR"}""";
        var first = await _client.SendAsync(SignedRequests.Build("stripe", "evt-1", body, "dev-secret"));
        var second = await _client.SendAsync(SignedRequests.Build("stripe", "evt-1", body, "dev-secret"));

        Assert.Equal(HttpStatusCode.Accepted, first.StatusCode);
        Assert.Equal(HttpStatusCode.Accepted, second.StatusCode);

        var firstPayload = await first.Content.ReadFromJsonAsync<IngestResponse>();
        var secondPayload = await second.Content.ReadFromJsonAsync<IngestResponse>();

        Assert.False(firstPayload!.Duplicate);
        Assert.True(secondPayload!.Duplicate);

        using var scope = _factory.Services.CreateScope();
        var db = scope.ServiceProvider.GetRequiredService<AppDbContext>();

        Assert.Equal(1, await db.WebhookEvents.CountAsync());

        var outbox = await db.OutboxMessages.SingleAsync();
        Assert.Equal("ledger.voucher.create", outbox.EventType);
        Assert.Contains("\"AmountCents\":1990", outbox.PayloadJson);
    }

    [Fact]
    public async Task Invalid_signature_is_rejected_without_writing_rows()
    {
        const string body = """{"orderId":42,"amountCents":1990,"currency":"EUR"}""";
        var response = await _client.SendAsync(SignedRequests.Build("stripe", "evt-2", body, "wrong-secret"));

        Assert.Equal(HttpStatusCode.Unauthorized, response.StatusCode);

        using var scope = _factory.Services.CreateScope();
        var db = scope.ServiceProvider.GetRequiredService<AppDbContext>();

        Assert.Equal(0, await db.WebhookEvents.CountAsync());
        Assert.Equal(0, await db.OutboxMessages.CountAsync());
    }

    private sealed record IngestResponse(Guid? Id, bool Duplicate);
}

public sealed class OutboxDispatchTests : IClassFixture<FailingSinkApiFactory>, IAsyncLifetime
{
    private readonly FailingSinkApiFactory _factory;
    private readonly HttpClient _client;

    public OutboxDispatchTests(FailingSinkApiFactory factory)
    {
        _factory = factory;
        _client = factory.CreateClient();
    }

    public async Task InitializeAsync() => await TestDatabase.ResetAsync(_factory.Services);

    public Task DisposeAsync() => Task.CompletedTask;

    [Fact]
    public async Task Failing_sink_retries_with_backoff_then_marks_dead()
    {
        var response = await _client.SendAsync(
            SignedRequests.Build("stripe", "evt-fail", """{"orderId":99,"amountCents":4500,"currency":"EUR"}""", "dev-secret"));

        Assert.Equal(HttpStatusCode.Accepted, response.StatusCode);

        var dispatcher = _factory.Services.GetRequiredService<OutboxDispatcher>();

        for (var attempt = 1; attempt <= 5; attempt++)
        {
            using (var prepScope = _factory.Services.CreateScope())
            {
                var prepDb = prepScope.ServiceProvider.GetRequiredService<AppDbContext>();
                var pending = await prepDb.OutboxMessages.SingleAsync();
                pending.NextAttemptAt = DateTimeOffset.UtcNow.AddSeconds(-1);
                await prepDb.SaveChangesAsync();
            }

            var processed = await dispatcher.ProcessOneAsync(CancellationToken.None);
            Assert.True(processed);
        }

        using var verifyScope = _factory.Services.CreateScope();
        var verifyDb = verifyScope.ServiceProvider.GetRequiredService<AppDbContext>();
        var row = await verifyDb.OutboxMessages.SingleAsync();

        Assert.Equal("Dead", row.Status);
        Assert.Equal(5, row.Attempts);
        Assert.Contains("503", row.LastError);
    }

    [Fact]
    public async Task Retry_resets_dead_delivery_to_pending()
    {
        await _client.SendAsync(
            SignedRequests.Build("stripe", "evt-retry", """{"orderId":105,"amountCents":2500,"currency":"EUR"}""", "dev-secret"));

        Guid id;
        using (var seedScope = _factory.Services.CreateScope())
        {
            var seedDb = seedScope.ServiceProvider.GetRequiredService<AppDbContext>();
            var row = await seedDb.OutboxMessages.SingleAsync();
            row.Status = "Dead";
            row.Attempts = 5;
            row.LastError = "Ledger returned 422";
            await seedDb.SaveChangesAsync();
            id = row.Id;
        }

        var response = await _client.PostAsync($"/deliveries/{id}/retry", content: null);

        Assert.Equal(HttpStatusCode.Accepted, response.StatusCode);

        using var verifyScope = _factory.Services.CreateScope();
        var verifyDb = verifyScope.ServiceProvider.GetRequiredService<AppDbContext>();
        var updated = await verifyDb.OutboxMessages.SingleAsync();

        Assert.Equal("Pending", updated.Status);
        Assert.Equal(0, updated.Attempts);
        Assert.Null(updated.LastError);
    }

    [Fact]
    public async Task Retry_rejects_already_sent_delivery_with_conflict()
    {
        await _client.SendAsync(
            SignedRequests.Build("stripe", "evt-sent", """{"orderId":106,"amountCents":2500,"currency":"EUR"}""", "dev-secret"));

        Guid id;
        using (var seedScope = _factory.Services.CreateScope())
        {
            var seedDb = seedScope.ServiceProvider.GetRequiredService<AppDbContext>();
            var row = await seedDb.OutboxMessages.SingleAsync();
            row.Status = "Sent";
            await seedDb.SaveChangesAsync();
            id = row.Id;
        }

        var response = await _client.PostAsync($"/deliveries/{id}/retry", content: null);

        Assert.Equal(HttpStatusCode.Conflict, response.StatusCode);
    }
}

public class WebhookApiFactory : WebApplicationFactory<Program>
{
    protected override void ConfigureWebHost(IWebHostBuilder builder)
    {
        var testConfig = new ConfigurationBuilder()
            .AddUserSecrets<WebhookApiFactory>()
            .AddEnvironmentVariables()
            .Build();

        var testConn = testConfig.GetConnectionString("Test")
            ?? throw new InvalidOperationException("Set ConnectionStrings:Test via dotnet user-secrets or env var.");

        builder.UseEnvironment("Testing");
        builder.UseSetting("ConnectionStrings:Default", "Host=unused;Database=unused");
        builder.ConfigureAppConfiguration((_, config) =>
        {
            config.AddInMemoryCollection(new Dictionary<string, string?>
            {
                ["ConnectionStrings:Default"] = "Host=unused;Database=unused",
                ["Webhook:Secret"] = "dev-secret"
            });
        });

        builder.ConfigureServices(services =>
        {
            var descriptor = services.SingleOrDefault(
                d => d.ServiceType == typeof(IDbContextOptionsConfiguration<AppDbContext>));
            if (descriptor is not null)
                services.Remove(descriptor);

            services.AddDbContext<AppDbContext>(opt => opt.UseNpgsql(testConn));
            services.RemoveAll<IHostedService>();
        });
    }
}

public sealed class FailingSinkApiFactory : WebhookApiFactory
{
    protected override void ConfigureWebHost(IWebHostBuilder builder)
    {
        base.ConfigureWebHost(builder);
        builder.ConfigureServices(services =>
        {
            services.RemoveAll<IOutboxSink>();
            services.AddScoped<IOutboxSink, FailingOutboxSink>();
        });
    }

    private sealed class FailingOutboxSink : IOutboxSink
    {
        public Task DeliverAsync(OutboxMessage message, CancellationToken ct) =>
            throw new HttpRequestException("downstream 503");
    }
}

internal static class TestDatabase
{
    public static async Task ResetAsync(IServiceProvider services)
    {
        using var scope = services.CreateScope();
        var db = scope.ServiceProvider.GetRequiredService<AppDbContext>();
        await db.Database.MigrateAsync();
        await db.Database.ExecuteSqlRawAsync("TRUNCATE TABLE webhook_events, outbox_messages;");
    }
}

internal static class SignedRequests
{
    public static HttpRequestMessage Build(
        string source,
        string idempotencyKey,
        string body,
        string secret)
    {
        var raw = Encoding.UTF8.GetBytes(body);
        var sig = Convert.ToHexStringLower(HMACSHA256.HashData(Encoding.UTF8.GetBytes(secret), raw));

        var req = new HttpRequestMessage(HttpMethod.Post, $"/webhooks/{source}")
        {
            Content = new StringContent(body, Encoding.UTF8, "application/json")
        };
        req.Headers.Add("Idempotency-Key", idempotencyKey);
        req.Headers.Add("X-Signature", sig);
        return req;
    }
}
