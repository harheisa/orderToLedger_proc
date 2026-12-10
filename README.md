# Order-to-Ledger Bridge (`OutboxRelay`)

[![CI](https://github.com/harheisa/orderToLedger_proc/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/harheisa/orderToLedger_proc/actions/workflows/ci.yml)

ASP.NET Core (.NET 10) + PostgreSQL service that turns paid-order webhooks into accounting vouchers without double-booking or losing orders when accounting is down.

## Why this exists

Calling an accounting API directly inside a webhook handler breaks the moment either side blinks:

- Save first, call second, crash in between: the order is recorded, accounting never hears about it.
- Call first, time out, sender retries: the same paid order gets booked twice.

This service separates **accepting an order** from **delivering it to accounting**, using PostgreSQL as the source of truth for both.

## What it does

1. `POST /webhooks/{source}` reads the raw request body bytes and verifies `X-Signature` (HMAC-SHA256, fixed-time comparison).
2. `OrderToVoucherMapper` validates `orderId`, `amountCents` (positive integer), and `currency` (3-letter code, defaulting to `EUR`), rejecting bad payloads with `400`.
3. Writes the raw input to `webhook_events` and a translated `ledger.voucher.create` entry to `outbox_messages` in one `SaveChangesAsync` transaction.
4. Enforces idempotency with a unique index on `(Source, IdempotencyKey)` instead of a check-then-insert race.
5. `OutboxDispatcher` (`BackgroundService`) polls due `Pending` rows with `FOR UPDATE SKIP LOCKED` and posts them via `HttpOutboxSink` (`IHttpClientFactory`).
6. Retries transient failures (`5xx`, `408`, `429`, timeouts) with exponential backoff (`2^attempts` seconds) up to 5 failures, then marks the row `Dead`. Permanent rejections (`4xx`) skip retries and go straight to `Dead`.
7. Exposes `GET /` (status table with a **Retry** button on `Dead` rows), `GET /deliveries?status=...`, and `POST /deliveries/{id}/retry` (atomic `Dead` -> `Pending` reset; `409 Conflict` if already `Pending` or `Sent`).

<img width="1901" height="359" alt="deliveries" src="https://github.com/user-attachments/assets/bb0652d6-bfe3-4b2b-be31-c8d4fb5d09ac" />


## How it works

| Piece | Role |
| --- | --- |
| `webhook_events` | Raw incoming payload kept for audit |
| `outbox_messages` | Translated voucher + delivery state (`Pending`, `Sent`, `Dead`) |
| `IOutboxSink` | Delivery boundary (`HttpOutboxSink` in runtime, stubbed in tests) |
| `/mock-ledger` | Built-in receiver; add `?failStatus=422` or `?failStatus=503` to simulate failures |

## Prerequisites

- .NET 10 SDK
- Local PostgreSQL (no Docker required)
- `dotnet-ef` (`dotnet tool install --global dotnet-ef`)

## Local setup

Create the dev and test databases:

```sql
CREATE DATABASE outbox_relay;
CREATE DATABASE outbox_relay_test;
```

Store connection strings in User Secrets (outside Git):

```powershell
dotnet user-secrets init --project OutboxRelay.Api
dotnet user-secrets set "ConnectionStrings:Default" "Host=localhost;Port=5230;Database=outbox_relay;Username=postgres;Password=YOUR_PASSWORD" --project OutboxRelay.Api

dotnet user-secrets init --project OutboxRelay.Tests
dotnet user-secrets set "ConnectionStrings:Test" "Host=localhost;Port=5230;Database=outbox_relay_test;Username=postgres;Password=YOUR_PASSWORD" --project OutboxRelay.Tests
```

Apply migrations and start the API:

```powershell
dotnet ef database update --project OutboxRelay.Api
dotnet run --project OutboxRelay.Api
```

Open `http://localhost:5230/` (match the port printed by `dotnet run`). In production, `Ledger:EndpointUrl` points to a separate service rather than `/mock-ledger`.

## Smoke test (Windows PowerShell 5.1)

```powershell
$port = 5230
$body = '{"orderId":201,"amountCents":1990,"currency":"EUR"}'
$hmac = [System.Security.Cryptography.HMACSHA256]::new([Text.Encoding]::UTF8.GetBytes("dev-secret"))
$sig  = ($hmac.ComputeHash([Text.Encoding]::UTF8.GetBytes($body)) | ForEach-Object { $_.ToString("x2") }) -join ""

$headers = @{ "Idempotency-Key" = "order-201"; "X-Signature" = $sig }
Invoke-RestMethod -Method Post "http://localhost:$port/webhooks/stripe" -Headers $headers -Body $body -ContentType "application/json"
Invoke-RestMethod -Method Post "http://localhost:$port/webhooks/stripe" -Headers $headers -Body $body -ContentType "application/json"
```

First call returns `duplicate: false`; second returns `duplicate: true` without creating a second outbox row. To watch failure and recovery, set `Ledger:EndpointUrl` in `OutboxRelay.Api/appsettings.Development.json` to `http://localhost:5230/mock-ledger?failStatus=422`, restart, send a new order, remove `?failStatus=422`, restart, and click **Retry** at `/`.

## Tests

```powershell
dotnet test
```

Integration tests run with `WebApplicationFactory<Program>` against `outbox_relay_test`, disable the background timer for determinism, and cover duplicate ingestion, invalid signatures, backoff to `Dead`, `Dead` -> `Pending` retry, and `409` on retrying a `Sent` row.

## Tradeoffs and known gaps

- **Recovery erases history:** `Attempts` is a per-cycle retry budget, so retrying resets `Attempts = 0` and clears `LastError`. Once a recovered voucher reaches `Sent`, it looks identical to one that succeeded on the first try. Next step: keep `Attempts` for retries and add `TotalAttempts` + `SentAt`.
- **Row lock held during HTTP delivery:** `FOR UPDATE SKIP LOCKED` prevents double-claims across instances, but holds a DB connection while `HttpOutboxSink` waits on the network. Next step for slow targets: claim with a short `Processing` + `locked_until` lease, then send outside the transaction.
- **No repository layer:** `AppDbContext` is already a unit of work; wrapping it hides Postgres constraints and locking.
