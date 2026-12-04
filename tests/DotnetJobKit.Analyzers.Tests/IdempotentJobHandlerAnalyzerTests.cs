using DotnetJobKit.Analyzers;
using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.CSharp.Testing;
using Microsoft.CodeAnalysis.Testing;

namespace DotnetJobKit.Analyzers.Tests;

/// <summary>
/// The snippets declare minimal stand-ins for the public signatures the analyzer matches by name
/// (IJobHandler, IdempotentJobAttribute, DbContext, Dapper.SqlMapper). The analyzer does not reference
/// DotnetJobKit itself, so these stubs exercise the same code path as user code.
/// </summary>
public class IdempotentJobHandlerAnalyzerTests
{
    private const string Prelude = """
        using System;
        using System.Data.Common;
        using System.IO;
        using System.Net.Http;
        using System.Threading;
        using System.Threading.Tasks;
        using DotnetJobKit.Handlers;
        using Microsoft.EntityFrameworkCore;
        using Dapper;

        namespace DotnetJobKit.Handlers
        {
            public sealed class JobContext { }

            public interface IJobHandler<in TJob> where TJob : notnull
            {
                Task HandleAsync(TJob job, JobContext context, CancellationToken cancellationToken);
            }

            [AttributeUsage(AttributeTargets.Class, Inherited = false, AllowMultiple = false)]
            public sealed class IdempotentJobAttribute : Attribute
            {
            }
        }

        namespace Microsoft.EntityFrameworkCore
        {
            public class DbContext
            {
                public Task<int> SaveChangesAsync(CancellationToken cancellationToken = default) => Task.FromResult(0);
                public int SaveChanges() => 0;
            }
        }

        namespace Dapper
        {
            public static class SqlMapper
            {
                public static Task<int> ExecuteAsync(this System.Data.IDbConnection connection, string sql) => Task.FromResult(0);
            }
        }

        public sealed record Job(string Id);

        """;

    private const string HandlerTemplate = """

        public sealed class Handler : IJobHandler<Job>
        {
            private readonly HttpClient _http = new HttpClient();

            public async Task HandleAsync(Job job, JobContext context, CancellationToken cancellationToken)
            {
                BODY
            }
        }
        """;

    private static string Handler(string body, string attribute = "") =>
        Prelude + attribute + HandlerTemplate.Replace("BODY", body);

    private static async Task Verify(string source, params DiagnosticResult[] expected)
    {
        var test = new CSharpAnalyzerTest<IdempotentJobHandlerAnalyzer, DefaultVerifier>
        {
            TestCode = source,
            ReferenceAssemblies = ReferenceAssemblies.Net.Net90,
        };
        test.ExpectedDiagnostics.AddRange(expected);
        await test.RunAsync();
    }

    private static DiagnosticResult Expected(string callDescription) =>
        new DiagnosticResult(IdempotentJobHandlerAnalyzer.DiagnosticId, DiagnosticSeverity.Warning)
            .WithLocation(0)
            .WithArguments("Handler", callDescription);

    [Fact]
    public async Task Flags_http_post_in_handler_without_idempotent_attribute()
    {
        var source = Handler(
            "await {|#0:_http.PostAsync(\"https://example.test/orders\", new StringContent(\"{}\"), cancellationToken)|};");

        await Verify(source, Expected("HttpClient.PostAsync"));
    }

    [Fact]
    public async Task Does_not_flag_handler_marked_idempotent()
    {
        var source = Handler(
            "await _http.PostAsync(\"https://example.test/orders\", new StringContent(\"{}\"), cancellationToken);",
            attribute: "[IdempotentJob]\n");

        await Verify(source);
    }

    [Fact]
    public async Task Does_not_flag_read_only_calls()
    {
        var source = Handler(
            """
            await _http.GetAsync("https://example.test/orders", cancellationToken);
            string text = File.ReadAllText("settings.json");
            System.Console.WriteLine(text);
            """);

        await Verify(source);
    }

    [Fact]
    public async Task Does_not_flag_side_effects_outside_handle_async()
    {
        var source = Prelude + """
            public sealed class Helper
            {
                private readonly HttpClient _http = new HttpClient();

                public Task Call() => _http.PostAsync("https://example.test", new StringContent("{}"));
            }
            """;

        await Verify(source);
    }

    [Fact]
    public async Task Does_not_flag_class_that_is_not_a_job_handler()
    {
        var source = Prelude + """
            public sealed class NotAHandler
            {
                private readonly HttpClient _http = new HttpClient();

                public async Task HandleAsync(Job job, CancellationToken cancellationToken)
                {
                    await _http.DeleteAsync("https://example.test/orders/1", cancellationToken);
                }
            }
            """;

        await Verify(source);
    }

    [Theory]
    [InlineData("{|#0:File.WriteAllText(\"out.txt\", \"x\")|};", "File.WriteAllText")]
    [InlineData("{|#0:File.Delete(\"out.txt\")|};", "File.Delete")]
    [InlineData("{|#0:Directory.CreateDirectory(\"out\")|};", "Directory.CreateDirectory")]
    [InlineData("await {|#0:new DbContext().SaveChangesAsync(cancellationToken)|};", "DbContext.SaveChangesAsync")]
    [InlineData("DbCommand cmd = null!; await {|#0:cmd.ExecuteNonQueryAsync(cancellationToken)|};", "DbCommand.ExecuteNonQueryAsync")]
    [InlineData("System.Data.IDbConnection conn = null!; await {|#0:conn.ExecuteAsync(\"delete from jobs\")|};", "SqlMapper.ExecuteAsync")]
    [InlineData("await {|#0:_http.SendAsync(new HttpRequestMessage(HttpMethod.Delete, \"https://example.test\"), cancellationToken)|};", "HttpClient.SendAsync")]
    public async Task Flags_known_external_side_effect_calls(string body, string expectedCall)
    {
        await Verify(Handler(body), Expected(expectedCall));
    }
}
