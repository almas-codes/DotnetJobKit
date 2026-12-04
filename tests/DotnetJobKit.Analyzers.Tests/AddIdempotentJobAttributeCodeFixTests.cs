using DotnetJobKit.Analyzers;
using DotnetJobKit.Analyzers.CodeFixes;
using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.CSharp.Testing;
using Microsoft.CodeAnalysis.Testing;

namespace DotnetJobKit.Analyzers.Tests;

public class AddIdempotentJobAttributeCodeFixTests
{
    private const string Prelude = """
        using System;
        using System.Data.Common;
        using System.IO;
        using System.Net.Http;
        using System.Threading;
        using System.Threading.Tasks;
        using DotnetJobKit.Handlers;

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

    private const string AttributeLine = "[global::DotnetJobKit.Handlers.IdempotentJobAttribute]\npublic sealed class Handler";

    private static async Task Verify(string body, string expectedFixedBody)
    {
        var source = Prelude + HandlerTemplate.Replace("BODY", body);
        var fixedSource = Prelude + HandlerTemplate.Replace("BODY", expectedFixedBody)
            .Replace("public sealed class Handler", AttributeLine);

        var test = new CSharpCodeFixTest<IdempotentJobHandlerAnalyzer, AddIdempotentJobAttributeCodeFixProvider, DefaultVerifier>
        {
            TestCode = source,
            FixedCode = fixedSource,
            ReferenceAssemblies = ReferenceAssemblies.Net.Net90,
        };
        test.ExpectedDiagnostics.Add(
            new DiagnosticResult(IdempotentJobHandlerAnalyzer.DiagnosticId, DiagnosticSeverity.Warning)
                .WithLocation(0)
                .WithArguments("Handler", "HttpClient.PostAsync"));
        await test.RunAsync();
    }

    [Fact]
    public async Task Adds_idempotent_attribute_to_flagged_handler()
    {
        await Verify(
            "await {|#0:_http.PostAsync(\"https://example.test\", new StringContent(\"{}\"), cancellationToken)|};",
            "await _http.PostAsync(\"https://example.test\", new StringContent(\"{}\"), cancellationToken);");
    }

    [Fact]
    public async Task Adds_attribute_for_file_write_too()
    {
        var test = new CSharpCodeFixTest<IdempotentJobHandlerAnalyzer, AddIdempotentJobAttributeCodeFixProvider, DefaultVerifier>
        {
            TestCode = Prelude + HandlerTemplate.Replace("BODY", "{|#0:File.WriteAllText(\"out.txt\", \"x\")|};"),
            FixedCode = Prelude + HandlerTemplate.Replace("BODY", "File.WriteAllText(\"out.txt\", \"x\");")
                .Replace("public sealed class Handler", AttributeLine),
            ReferenceAssemblies = ReferenceAssemblies.Net.Net90,
        };
        test.ExpectedDiagnostics.Add(
            new DiagnosticResult(IdempotentJobHandlerAnalyzer.DiagnosticId, DiagnosticSeverity.Warning)
                .WithLocation(0)
                .WithArguments("Handler", "File.WriteAllText"));
        await test.RunAsync();
    }
}
