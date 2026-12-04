# AGENTS.md

## Purpose
DotnetJobKit is a lightweight, database-backed background job runtime for .NET. Jobs are durable rows; a single hosted coordinator atomically claims up to `MaxConcurrency` jobs under a lease, runs handlers outside any DB transaction, then commits the outcome fenced by `AttemptCount` (or a lease token). It replaces ephemeral `Channel<T>`/`BackgroundService` queues when work must survive restarts, without Hangfire/Quartz weight. Delivery is at-least-once (`docs/FAILURE-MODEL.md`).

## Tech stack
- .NET SDK 10, `net10.0` only (set in `Directory.Build.props` and each csproj), C# `latest`, nullable + implicit usings on, `AnalysisLevel=latest-recommended`, warnings not errors.
- Core deps: `Microsoft.Extensions.{DependencyInjection.Abstractions,Hosting.Abstractions,Logging.Abstractions,Options}` 10.0.12. Payloads use `System.Text.Json` (`JsonSerializerDefaults.Web`).
- Providers: `Microsoft.Data.Sqlite` 10.0.12, `Npgsql` 10.0.1, `MySqlConnector` 2.5.0, `Microsoft.EntityFrameworkCore.Relational` 10.0.12.
- Tests: xUnit 2.9.3, `Microsoft.NET.Test.Sdk` 17.14.1, coverlet. Benchmarks: BenchmarkDotNet 0.15.2.
- Solution file is `DotnetJobKit.slnx` (XML solution format). No CI workflows, no Docker, no `.editorconfig`.

## Repo map
| Path | Responsibility |
|---|---|
| `src/DotnetJobKit/` | Core: abstractions, DI, submitter, execution kernel, handlers registry, cron parser, `InMemoryJobStore` |
| `src/DotnetJobKit.Sqlite/` | `SqliteJobStore` (single connection + `SemaphoreSlim`, WAL, `BEGIN IMMEDIATE`); only store implementing `IEnlistedJobStore` |
| `src/DotnetJobKit.PostgreSql/` | `PostgreSqlJobStore` (`FOR UPDATE SKIP LOCKED`, `COPY` bulk insert) |
| `src/DotnetJobKit.MySql/` | `MySqlJobStore` |
| `src/DotnetJobKit.EntityFrameworkCore/` | `EnqueueInTransactionAsync(job, DbContext)` wrapper over core transactional enqueue |
| `src/DotnetJobKit.Analyzers/` | Roslyn analyzer `DJK0001` (netstandard2.0, `IsRoslynComponent`). Matches API names by fully qualified string, so it does **not** reference the core assembly. Rules are tracked in `AnalyzerReleases.*.md` |
| `src/DotnetJobKit.Analyzers.CodeFixes/` | DJK0001 code fix (adds `[global::DotnetJobKit.Handlers.IdempotentJobAttribute]`). Separate assembly because it references Roslyn Workspaces, which the analyzer assembly must not (RS1038) |
| `tests/DotnetJobKit.Analyzers.Tests/` | Analyzer and code-fix tests (`Microsoft.CodeAnalysis.CSharp.Analyzer.Testing` + `CodeFix.Testing`, `DefaultVerifier`); snippets use stub types with the real names |
| `tests/DotnetJobKit.Tests/` | Fast unit tests (in-memory store, cron, deadline engine) |
| `tests/DotnetJobKit.IntegrationTests/` | Hosted-runtime, SQLite, failure, concurrency, scale tests; PG/MySQL tests need env vars |
| `benchmarks/DotnetJobKit.Benchmarks/` | BenchmarkDotNet: Channel baseline vs in-memory, SQLite claim fencing modes |
| `tools/DotnetJobKit.PerfRunner/` | 1M/10M insert+claim CLI across providers (in `.slnx`) |
| `tools/DotnetJobKit.ExecutionPerfRunner/`, `PostgresExplainRunner/`, `SqliteMultiProcessWorker/` | Perf/diagnostic exes **intentionally not in `.slnx`**: they are run ad hoc, the worker is launched via `dotnet run` by `SqliteMultiProcessTests`, and keeping them out keeps the default build and warning count focused on shipped code |
| `samples/MinimalApi/` | Web sample + `/admin` dashboard and `/admin/api/*` endpoints (SQLite) |
| `samples/Worker/` | Worker-service sample (SQLite) |
| `docs/` | Architecture, failure model, perf reports, raw benchmark logs |

Dependency direction: every provider, the EF package, samples, tests, benchmarks and tools reference `src/DotnetJobKit`; nothing in `src/DotnetJobKit` references a provider. Core exposes internals only to the two test projects (`InternalsVisibleTo`).

## Commands (run from repo root)
| Task | Command | Status |
|---|---|---|
| Build | `dotnet build DotnetJobKit.slnx` | verified: 0 errors, 0 warnings (was 105 CA/CS warnings before the warning cleanup) |
| Unit tests | `dotnet test tests/DotnetJobKit.Tests/DotnetJobKit.Tests.csproj` | verified: 8 passed |
| Analyzer tests | `dotnet test tests/DotnetJobKit.Analyzers.Tests/DotnetJobKit.Analyzers.Tests.csproj` | verified: 14 passed (12 analyzer + 2 code fix) |
| Integration tests | `dotnet test tests/DotnetJobKit.IntegrationTests/DotnetJobKit.IntegrationTests.csproj` | verified: 44 passed, ~31 s after warning cleanup (PG/MySQL paths no-op without env vars) |
| Run samples | `dotnet run --project samples/MinimalApi -- --urls http://localhost:5022` (`/admin`, `/admin/api/summary`, `POST /jobs/ping`) / `dotnet run --project samples/Worker -- --demo-all` | verified: MinimalApi endpoints return expected codes; Worker runs all demo jobs (see README) |
| Perf runner (small) | `dotnet run -c Release --project tools/DotnetJobKit.PerfRunner -- --jobs=10000 --providers=sqlite` | verified; **overwrites `docs/PERFORMANCE-REPORT*.md/json`**, so run `git checkout -- docs/PERFORMANCE-REPORT.md docs/PERFORMANCE-REPORT.json` afterwards unless recording a new report |
| Benchmarks | `dotnet run -c Release --project benchmarks/DotnetJobKit.Benchmarks [-- --quick]` | unverified (long) |
| Perf runner | `dotnet run -c Release --project tools/DotnetJobKit.PerfRunner -- --jobs=N --providers=sqlite,postgres,mysql [--claim-only]` | unverified |
| Format | `dotnet format DotnetJobKit.slnx --verify-no-changes` (no repo config) | unverified |

Env vars: `DOTNETJOBKIT_PG_CONNECTION`, `DOTNETJOBKIT_MYSQL_CONNECTION` (PG/MySQL tests silently `return` when unset; see `docs/LOCAL-DATABASE.example.md`), `DOTNET_JOBKIT_MEGA_JOBS` (integration backlog size, default 100,000), `DOTNET_JOBKIT_RUN_10M=1`. PerfRunner reads `DOTNETJOBKIT_MEGA_JOBS` (no underscore after DOTNET). Integration tests run serially (`AssemblyInfo.cs`).

## Architecture
- **Registration** (`src/DotnetJobKit/DependencyInjection/ServiceCollectionExtensions.cs`): `AddDotnetJobKit(options)` registers `TimeProvider`, `IJobWakeSignal`, `JobHandlerRegistry`, `IJobSubmitter`→`JobSubmitter`, `JobExecutionKernel`, and hosted `JobRuntimeCoordinator` + `RetentionMaintenanceService`. Storage is a separate call: `AddDotnetJobKitInMemoryStorage()`, `AddDotnetJobKitSqlite(cs)`, `AddDotnetJobKitPostgreSql(cs)`, `AddDotnetJobKitMySql(cs)` (each `TryAddSingleton<IJobStore, …>`). Handlers: `AddDotnetJobHandler<TJob, THandler>(contract, queue = "default", contractVersion = 1)` adds a `JobContractRegistration` and scoped handler.
- **Submit** (`Client/JobSubmitter.cs`): resolve registration by CLR type → JSON payload → size check (`PayloadMaxBytes`) → `IJobStore.SubmitAsync(JobSubmitRequest)` → `IJobWakeSignal.Notify()`. Extras in `Client/JobSubmitterExtensions.cs`: `EnqueueWithUniqueKeyAsync`, `EnqueueRecurringAsync` (5-field UTC cron, `Scheduling/CronFiveFieldParser.cs`), `ContinueWithAsync`. Transactional enqueue (`Client/TransactionalEnqueueExtensions.cs`) requires the store to implement `Abstractions/IEnlistedJobStore.cs` (SQLite only). These extensions cast to the concrete `JobSubmitter`.
- **Execute** (`Execution/JobExecutionKernel.cs`, hosted by `Runtime/JobRuntimeCoordinator.cs`): loop = process due deadlines (`DeadlineEngine`: lease renewal, timeouts, cancellation polls) → `ClaimBatchAsync` for free capacity → per job: DI scope, deserialize by `(ContractName, ContractVersion)`, invoke `IJobHandler<T>.HandleAsync(job, JobContext, ct)` → `CommitOutcomeAsync` (success / failure with retry via `Runtime/RetryDelayCalculator.cs` / cancelled). `StaleOwner` results are logged and ignored. Sleeps until next deadline/eligible time or wake signal.
- **States** (`Abstractions/JobState.cs`): `Ready`, `Leased`, `Succeeded`, `Dead`, `Cancelled`. `EligibleAt` = claimable-at for Ready, lease expiry for Leased. See `docs/ARCHITECTURE.md`.
- **Store contract** (`Abstractions/IJobStore.cs`): atomic operations only (submit, claim, maintain/renew leases, commit/settle, cancel, admin list/requeue/delete, retention purge). No repository layer.

## Conventions
- File-scoped namespaces matching folders (`DotnetJobKit.Execution`, …); `sealed` classes; options as `sealed` POCOs with defaults (`Configuration/`).
- Large stores are `partial` classes split by concern: `XJobStore.cs`, `.Execution.cs`, `.Admin.cs`, `.DataSource.cs`; schema DDL in `XSchema.cs` (`CREATE TABLE IF NOT EXISTS`, table `djk_jobs` for PG/MySQL, `Jobs` for SQLite); each provider has its own `ServiceCollectionExtensions.cs` and `XJobStoreOptions.cs`.
- Constructor DI with `IOptions<T>`; time always via injected `TimeProvider` (stores take `now` as a parameter); async everywhere with `CancellationToken` last and `.ConfigureAwait(false)` in library code.
- Errors: `InvalidOperationException` for misuse; kernel catches handler exceptions and records failure; never hold a DB transaction across handler execution.
- Tests: xUnit `[Fact]`/`[InlineData]`, `Snake_case_behavior_description` method names, `Assert.*` only (no mocking library); unit tests drive `InMemoryJobStore` directly, runtime tests build a `Host.CreateApplicationBuilder()` host; `Helpers/FakeTimeProvider.cs` for time.

## Where to change X
- **New job type (app or sample)**: record payload + `IJobHandler<T>` class, register with `AddDotnetJobHandler<T, H>("contract.name", "queue")`. Bump `contractVersion` instead of breaking an existing payload shape.
- **New `IJobStore` operation**: add to `Abstractions/IJobStore.cs`, then implement in all four stores (`Storage/InMemoryJobStore*.cs`, `SqliteJobStore*.cs`, `PostgreSqlJobStore*.cs`, `MySqlJobStore*.cs`) and cover with in-memory unit test + SQLite integration test.
- **New storage provider**: new `src/DotnetJobKit.<Db>/` project referencing core; implement `IJobStore` (optionally `IEnlistedJobStore`), schema class, options, `AddDotnetJobKit<Db>` extension; add to `DotnetJobKit.slnx` and the integration test csproj.
- **Runtime/option change**: `Configuration/DotnetJobKitOptions.cs` + consumer in `Execution/JobExecutionKernel.cs` or `Runtime/`.
- **Admin endpoint**: `samples/MinimalApi/Program.cs` (`/admin/api/*`, backed by `IJobStore` admin methods).
- **Tests**: pure logic → `tests/DotnetJobKit.Tests/`; hosted/provider behavior → `tests/DotnetJobKit.IntegrationTests/` (guard PG/MySQL on env vars like existing tests).
- **New analyzer rule**: add the `DiagnosticDescriptor` in `src/DotnetJobKit.Analyzers/` and a row in `AnalyzerReleases.Unshipped.md` (move to `Shipped` on release); add tests (valid + invalid snippet) in `tests/DotnetJobKit.Analyzers.Tests/`; document the rule and its false-negative limits in README §"Idempotent Handlers". Analyzer references must stay `netstandard2.0`; do not reference `Microsoft.CodeAnalysis.Workspaces` from that assembly (RS1038), so code fixes go in `src/DotnetJobKit.Analyzers.CodeFixes/` (a separate netstandard2.0 assembly that references the analyzer project).
- **`[IdempotentJob]`**: `src/DotnetJobKit/Handlers/IdempotentJobAttribute.cs`. Declaration only; the runtime must not read it. The analyzer matches it by full name `DotnetJobKit.Handlers.IdempotentJobAttribute`, so renaming it breaks DJK0001.

## Guardrails
- Do not edit or commit `bin/`, `obj/`, `.vs/`, `*.user`, `*.db*`, `docs/benchmarks/environment.local.ps1` (gitignored, may hold local credentials). Never put real connection strings in tracked files.
- `docs/benchmarks/**`, `docs/PERFORMANCE-REPORT*.{md,json}`, `docs/perf-*.log` are recorded run outputs; PerfRunner/ExecutionPerfRunner overwrite them. Do not hand-edit numbers.
- No lock files exist (no `packages.lock.json`, no central package management); package versions live in each csproj. Ask before adding dependencies; core must stay free of Dapper, Polly, Newtonsoft.Json, Hangfire (`docs/DEPENDENCIES.md`).
- Public surface to keep stable: `IJobHandler<T>`, `JobContext`, `IJobSubmitter` + extension methods, `IJobStore`, `IEnlistedJobStore`, `AddDotnetJobKit*` / `AddDotnetJobHandler` signatures, `DotnetJobKitOptions` property names, existing table/column schemas, and stored contract names/versions.
- Preserve invariants: claim is bounded by free capacity; settlement fenced by `(JobId, AttemptCount[, LeaseToken], State=Leased)`; handlers run outside DB transactions.
- Warning policy: the build must stay at 0 warnings. Test and benchmark projects turn off **CA1707** (Snake_Case test and benchmark names are the convention here); that is a project-level `NoWarn`, not a pragma. Do not add `#pragma` or blanket `NoWarn` for other rules; fix the code. Diagnostics counters (`JobStoreDiagnostics`, `ExecutionKernelDiagnostics`) are read-only properties; the code mutates them through `Interlocked` helpers.
- `SqliteJobBulkInserter.InsertReadyJobsAsync` has `cancellationToken` last (CA1068); callers that passed it positionally must use `cancellationToken:`.
- `IdempotentJobAttribute` and the analyzer are additive. The `Microsoft.CodeAnalysis.*` 4.14 packages are dependencies of the analyzer project only (`PrivateAssets=all`). The analyzer test project pins `Microsoft.CodeAnalysis.CSharp` and `Workspaces` 4.14.0 because the testing package otherwise pulls 1.0.1 (NU1701).
- `README.md` is maintained against the code. Check names (`IJobSubmitter`, `JobContext`, `Task`, `LeaseDuration`) and the `net10.0`-only claim when you change the public surface.
- Before finishing: `dotnet build DotnetJobKit.slnx` (0 warnings) and the test commands above.
