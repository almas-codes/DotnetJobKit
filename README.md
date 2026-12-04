# DotnetJobKit: a database-backed background job runner for .NET

DotnetJobKit is a database-backed background job runner for .NET 10 (ASP.NET Core and worker services). Jobs are durable rows in SQLite, PostgreSQL, or MySQL, claimed under leases, and run by your typed handlers outside any database transaction, so background work survives restarts without Hangfire or Quartz.

[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](LICENSE)
![Target: net10.0](https://img.shields.io/badge/target-net10.0-512BD4.svg)

> **Status:** pre-release. Packages are not published to NuGet yet; you reference the projects directly (see [Quick start](#quick-start)).

## Contents

- [Features](#features)
- [Why not Hangfire or Quartz.NET?](#why-not-hangfire-or-quartznet)
- [Quick start](#quick-start)
- [Usage example](#usage-example)
- [Providers](#providers-sqlite-postgresql-mysql-and-ef-core)
- [Delivery guarantees](#delivery-guarantees)
- [Analyzer rules (DJK0001)](#analyzer-rules-djk0001)
- [Performance](#performance)
- [FAQ](#faq)
- [Roadmap](#roadmap)
- [License](#license)

## Features

- **Durable jobs in your database.** Each job is a row. A job survives process restarts and is picked up again after its lease expires.
- **Atomic claiming with leases.** A worker claims up to `MaxConcurrency` jobs in one short transaction. Settlement is fenced by `AttemptCount`, so a late worker cannot overwrite a newer attempt.
- **Handlers run outside database transactions.** No connection is held while your code runs.
- **Retries and dead-lettering.** Exponential backoff with jitter (`RetryPolicyOptions`). Jobs that exhaust their attempts move to `Dead`, and the store can requeue them.
- **Scheduling.** `ScheduleAsync` for a future time, `EnqueueRecurringAsync` for 5-field UTC cron expressions, `ContinueWithAsync` for chaining, and `CancelAsync`.
- **Deduplication.** `EnqueueWithUniqueKeyAsync` rejects a second job with the same key while the first is pending or leased.
- **Named queues.** Each handler registers on a queue; each host lists the queues it consumes.
- **Cooperative timeouts and lease renewal.** Long handlers keep their lease alive; `ExecutionTimeout` requests cancellation.
- **Retention.** Succeeded and failed rows are purged in batches after configurable retention periods.
- **Transactional enqueue (SQLite).** Enqueue a job in the same transaction as your Entity Framework Core writes, through `DotnetJobKit.EntityFrameworkCore`.
- **Idempotency analyzer.** The `DotnetJobKit.Analyzers` Roslyn package warns when a handler performs HTTP, file, or database writes without `[IdempotentJob]`, and offers a code fix. See [Analyzer rules](#analyzer-rules-djk0001).
- **Sample admin API.** The MinimalApi sample exposes `/admin` with counts, a job list, and retry and delete actions for dead jobs.

## Why not Hangfire or Quartz.NET?

Hangfire and Quartz.NET are mature and well known. Choose them when their strengths matter more to you than DotnetJobKit's.

| | DotnetJobKit | Hangfire | Quartz.NET |
| :--- | :--- | :--- | :--- |
| Main purpose | Durable background work in a few types and one table | Background jobs with a built-in dashboard | Scheduler with triggers, calendars and clustering |
| Job definition | Typed payload record + `IJobHandler<T>` | Method calls (serialized expressions) | `IJob` with a data map |
| Storage | SQLite, PostgreSQL, MySQL, in-memory | SQL Server and other storage packages | Several ADO.NET stores |
| Built-in dashboard | No (sample admin API only) | Yes | No |
| Transactional enqueue with EF Core | Yes, SQLite store only | Possible with its storage APIs | Application-specific |
| Production track record | New project; not yet battle-tested at scale | Long history and large user base | Long history and large user base |
| Commercial features | None; MIT | Some features require a paid plan | Apache 2.0 |

Pick DotnetJobKit when you want a small dependency footprint, typed handlers, and job state in a database you already run, and you can accept a young project. Pick Hangfire when you need its dashboard today. Pick Quartz.NET when scheduling calendars and cluster-wide triggers are the core problem.

## Quick start

Requirements: the .NET 10 SDK. Clone the repository and run the checks and both samples:

```powershell
git clone https://github.com/almas-codes/DotnetJobKit.git
cd DotnetJobKit
dotnet build DotnetJobKit.slnx
dotnet test tests/DotnetJobKit.Tests/DotnetJobKit.Tests.csproj
dotnet run --project samples/Worker -- --demo-all
dotnet run --project samples/MinimalApi -- --urls http://localhost:5022
```

The Worker sample enqueues sample jobs and logs `Handled job ...` lines. The MinimalApi sample serves the admin dashboard at `http://localhost:5022/admin`.

To use the runtime in your own app before a NuGet release, add a project reference to the core project and the storage project you need:

```xml
<ItemGroup>
  <ProjectReference Include="path\to\DotnetJobKit\src\DotnetJobKit\DotnetJobKit.csproj" />
  <ProjectReference Include="path\to\DotnetJobKit\src\DotnetJobKit.Sqlite\DotnetJobKit.Sqlite.csproj" />
</ItemGroup>
```

Console apps also need `Microsoft.Extensions.Hosting` for `Host.CreateApplicationBuilder` (ASP.NET Core and worker SDKs include it).

## Usage example

This program was compiled and run against the repository's SQLite project. It enqueues one job, the handler logs it, and the host shuts down cleanly.

```csharp
using DotnetJobKit.Abstractions;
using DotnetJobKit.DependencyInjection;
using DotnetJobKit.Handlers;
using DotnetJobKit.Sqlite;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

var builder = Host.CreateApplicationBuilder(args);

builder.Services.AddDotnetJobKit(options =>
{
    options.MaxConcurrency = 4;
    options.Queues = ["default"];
});
builder.Services.AddDotnetJobKitSqlite("Data Source=jobs.db");
builder.Services.AddDotnetJobHandler<SendWelcomeEmailJob, SendWelcomeEmailHandler>("email.welcome.send");

using var host = builder.Build();
await host.StartAsync();

var submitter = host.Services.GetRequiredService<IJobSubmitter>();
var jobId = await submitter.EnqueueAsync(new SendWelcomeEmailJob("dev@example.test"));
Console.WriteLine($"Enqueued {jobId}");

await Task.Delay(TimeSpan.FromSeconds(2));
await host.StopAsync();

public sealed record SendWelcomeEmailJob(string EmailAddress);

public sealed class SendWelcomeEmailHandler(ILogger<SendWelcomeEmailHandler> logger) : IJobHandler<SendWelcomeEmailJob>
{
    public Task HandleAsync(SendWelcomeEmailJob job, JobContext context, CancellationToken cancellationToken)
    {
        logger.LogInformation("Welcome email to {Email} (attempt {Attempt})", job.EmailAddress, context.AttemptCount);
        return Task.CompletedTask;
    }
}
```

In a web app, inject `IJobSubmitter` into endpoints and call `EnqueueAsync` or `ScheduleAsync`. The MinimalApi sample shows this with `POST /jobs/ping`.

## Providers: SQLite, PostgreSQL, MySQL, and EF Core

| Provider | Registration | Status in this repository |
| :--- | :--- | :--- |
| SQLite | `AddDotnetJobKitSqlite("Data Source=jobs.db")` | Used by the samples and the integration suite. Exercised end to end. |
| PostgreSQL | `AddDotnetJobKitPostgreSql(connectionString)` | Implemented (`FOR UPDATE SKIP LOCKED`, `COPY` bulk insert). Its integration tests run only when `DOTNETJOBKIT_PG_CONNECTION` is set, so they were not run for the latest release. |
| MySQL | `AddDotnetJobKitMySql(connectionString)` | Implemented. Its tests run only when `DOTNETJOBKIT_MYSQL_CONNECTION` is set; not run for the latest release. |
| In-memory | `AddDotnetJobKitInMemoryStorage()` | For unit and integration tests. Not durable. |
| EF Core transactional enqueue | `using DotnetJobKit.EntityFrameworkCore;` then `jobs.EnqueueInTransactionAsync(job, dbContext, ct)` | Works with the SQLite store only (`IEnlistedJobStore`). |

Transactional enqueue, shown with EF Core (fragment; `Order`, `ProcessPaymentJob` and `jobs` are your types and injected `IJobSubmitter`):

```csharp
await using var transaction = await dbContext.Database.BeginTransactionAsync(cancellationToken);

dbContext.Orders.Add(new Order { Id = orderId, Total = 99.99m });
await dbContext.SaveChangesAsync(cancellationToken);

await jobs.EnqueueInTransactionAsync(new ProcessPaymentJob(orderId, 99.99m), dbContext, cancellationToken);

await transaction.CommitAsync(cancellationToken);
```

If the transaction rolls back, the order and the job both disappear. This is the outbox pattern, implemented with the job row in the same database.

## Delivery guarantees

Delivery is **at-least-once**. A handler may run more than once for the same job: after a crash, after a lease expires while the handler is still running, or after a retry. The runtime never commits a stale worker's result over a newer attempt, and handlers run outside database transactions.

Read [docs/FAILURE-MODEL.md](docs/FAILURE-MODEL.md) for the crash windows, stale-owner rules, timeout behavior, and cancellation. Make external side effects idempotent (unique keys, upserts, idempotency headers), then mark the handler `[IdempotentJob]`.

## Analyzer rules (DJK0001)

The `DotnetJobKit.Analyzers` package (source in [src/DotnetJobKit.Analyzers](src/DotnetJobKit.Analyzers/IdempotentJobHandlerAnalyzer.cs)) reports one rule:

| Rule | Severity | Fires when |
| :--- | :---: | :--- |
| **DJK0001** | Warning | A class implementing `IJobHandler<T>` without `[IdempotentJob]` calls one of the APIs below directly inside its `HandleAsync` body. |

Flagged calls:

| Area | Methods |
| :--- | :--- |
| `HttpClient`, `HttpMessageInvoker` | `Send`, `SendAsync`, `PostAsync`, `PutAsync`, `PatchAsync`, `DeleteAsync` |
| `System.IO.File` | `Create`, `CreateText`, `Delete`, `Move`, `Copy`, `Replace`, `AppendText`, `WriteAll*`, `AppendAll*` |
| `System.IO.Directory` | `CreateDirectory`, `Delete`, `Move` |
| `DbCommand` (ADO.NET, including derived providers) | `ExecuteNonQuery`, `ExecuteNonQueryAsync` |
| `DbContext` (EF Core) | `SaveChanges`, `SaveChangesAsync` |
| Dapper `SqlMapper` | `Execute`, `ExecuteAsync` |

Limits, stated plainly:
- Read-only calls (`HttpClient.GetAsync`, `File.ReadAllText`, `ExecuteScalar`, `ExecuteReader`) are not flagged.
- Only calls written directly in `HandleAsync` (lambdas included) are checked. Side effects inside injected services or helper methods are **not** detected, so the rule can miss them.
- Matching uses fully qualified type names, so the analyzer does not reference DotnetJobKit.

The **code fix** (`DotnetJobKit.Analyzers.CodeFixes`, a separate assembly) offers "Mark handler as [IdempotentJob]" and adds the attribute to the class. Mark a handler only after you have checked that its side effects can repeat safely.

Add the analyzer to a project with a project reference:

```xml
<ProjectReference Include="path\to\DotnetJobKit\src\DotnetJobKit.Analyzers\DotnetJobKit.Analyzers.csproj"
                  OutputItemType="Analyzer" ReferenceOutputAssembly="false" />
```

## Performance

Only numbers measured for this repository are listed here. Recorded earlier runs, with their own hardware notes, are in [docs/PERFORMANCE-REPORT.md](docs/PERFORMANCE-REPORT.md) and [docs/PERFORMANCE-REPORT-10M.md](docs/PERFORMANCE-REPORT-10M.md).

Measured on **2026-12-04** with `tools/DotnetJobKit.PerfRunner` (Release build), SQLite, one run:

| Hardware | Software | Jobs | Insert | Claim (batch 16) | Working set |
| :--- | :--- | ---: | ---: | ---: | ---: |
| AMD Ryzen 7 5825U (8 cores, 16 threads), 13.8 GB RAM, Windows 11 Home | .NET SDK 10.0.401 | 10,000 | 0.3 s (34,539 jobs/s) | 20.0 ms | 29 MB |

This is a single small run for a smoke test, not a benchmark. Treat it as a sanity check, and use the BenchmarkDotNet project (`benchmarks/DotnetJobKit.Benchmarks`) for comparisons.

## FAQ

**How do I run background jobs in .NET without Hangfire?**
Register the runtime with `AddDotnetJobKit()`, choose a storage provider such as `AddDotnetJobKitSqlite(...)`, register each handler with `AddDotnetJobHandler<TJob, THandler>(contract)`, and inject `IJobSubmitter` to enqueue. The [usage example](#usage-example) is a complete program.

**Is background job processing in .NET at-least-once?**
Yes. A job can run again after a crash or lease expiry. Make handlers idempotent and mark them `[IdempotentJob]`. See [Delivery guarantees](#delivery-guarantees).

**How do I enqueue a job in the same transaction as my Entity Framework Core changes?**
Use `EnqueueInTransactionAsync` from `DotnetJobKit.EntityFrameworkCore` inside your open transaction. It currently works with the SQLite store only.

**Can DotnetJobKit use PostgreSQL or MySQL as the job store?**
Yes, through `AddDotnetJobKitPostgreSql` and `AddDotnetJobKitMySql`. Their integration tests need database connection strings in environment variables, and they have not been run for the latest release. See [Providers](#providers-sqlite-postgresql-mysql-and-ef-core).

**How do I schedule a recurring job with cron in .NET?**
Call `EnqueueRecurringAsync(job, "*/5 * * * *")`. The parser accepts 5-field cron expressions in UTC.

**How do failed background jobs get retried, and what happens after the last attempt?**
Retries use exponential backoff with jitter, configured by `RetryPolicyOptions` (defaults: 3 attempts, 30 s initial delay, 1 h cap). After the last attempt the job moves to `Dead`. The MinimalApi sample's `/admin` page can requeue or delete dead jobs.

**Does DotnetJobKit need Redis, RabbitMQ, or another broker?**
No. Jobs are stored in the database you already use for SQLite, PostgreSQL, or MySQL.

**Does DotnetJobKit include a dashboard?**
No. The MinimalApi sample includes a small `/admin` page and JSON endpoints that you can copy. A packaged dashboard is not part of this project.

## Roadmap

- Publish NuGet packages for the core runtime and the SQLite, PostgreSQL, and MySQL stores.
- Run the PostgreSQL and MySQL integration tests in CI with database service containers.
- Extend transactional enqueue beyond SQLite.
- Extend DJK0001 coverage, for example to handlers that call injected services known to perform I/O.

Milestones are plans, not commitments. Open an issue to discuss priorities.

## License

DotnetJobKit is released under the [MIT License](LICENSE).
