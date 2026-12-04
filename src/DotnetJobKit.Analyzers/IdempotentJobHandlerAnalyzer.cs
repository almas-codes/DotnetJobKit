using System;
using System.Collections.Immutable;
using System.Linq;
using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.CSharp;
using Microsoft.CodeAnalysis.CSharp.Syntax;
using Microsoft.CodeAnalysis.Diagnostics;

namespace DotnetJobKit.Analyzers;

/// <summary>
/// DJK0001: inside <c>HandleAsync</c> of a <c>DotnetJobKit.Handlers.IJobHandler&lt;T&gt;</c> implementation
/// that is not marked <c>[IdempotentJob]</c>, a call to a well-known external side-effect API is reported
/// at the call site. Delivery is at-least-once, so such a handler can run twice for one job.
/// </summary>
/// <remarks>
/// Only calls written directly in <c>HandleAsync</c> (lambdas included) are inspected. Calls hidden behind
/// injected services or helper methods are not seen, so the analyzer can miss side effects but does not guess.
/// Base types are walked, so derived implementations (for example <c>SqlCommand</c> or a user
/// <c>DbContext</c> subclass) match their base API.
/// </remarks>
[DiagnosticAnalyzer(LanguageNames.CSharp)]
public sealed class IdempotentJobHandlerAnalyzer : DiagnosticAnalyzer
{
    public const string DiagnosticId = "DJK0001";

    private const string HandlerInterfaceNamespace = "DotnetJobKit.Handlers";
    private const string HandlerInterfaceMetadataName = "IJobHandler`1";
    private const string IdempotentAttributeName = "IdempotentJobAttribute";
    private const string HandleMethodName = "HandleAsync";

    private static readonly DiagnosticDescriptor Rule = new(
        id: DiagnosticId,
        title: "Job handler performs external side effects without [IdempotentJob]",
        messageFormat: "Job handler '{0}' calls {1} but is not marked [IdempotentJob]; at-least-once delivery can run it more than once",
        category: "Reliability",
        defaultSeverity: DiagnosticSeverity.Warning,
        isEnabledByDefault: true,
        description: "Handlers run at least once. Mark a handler [IdempotentJob] only when its external side effects are safe to repeat; otherwise make them idempotent (unique keys, upserts, idempotency headers).");

    public override ImmutableArray<DiagnosticDescriptor> SupportedDiagnostics { get; } = ImmutableArray.Create(Rule);

    public override void Initialize(AnalysisContext context)
    {
        context.ConfigureGeneratedCodeAnalysis(GeneratedCodeAnalysisFlags.None);
        context.EnableConcurrentExecution();
        context.RegisterSyntaxNodeAction(AnalyzeInvocation, SyntaxKind.InvocationExpression);
    }

    private static void AnalyzeInvocation(SyntaxNodeAnalysisContext context)
    {
        var invocation = (InvocationExpressionSyntax)context.Node;

        // Only the nearest enclosing method matters: calls in lambdas inside HandleAsync still count.
        var enclosingMethod = invocation.Ancestors().OfType<MethodDeclarationSyntax>().FirstOrDefault();
        if (enclosingMethod is null || enclosingMethod.Identifier.ValueText != HandleMethodName)
            return;

        if (context.SemanticModel.GetDeclaredSymbol(enclosingMethod, context.CancellationToken) is not IMethodSymbol handleMethod
            || handleMethod.IsStatic)
            return;

        var handlerType = handleMethod.ContainingType;
        if (handlerType is null || handlerType.TypeKind != TypeKind.Class)
            return;
        if (!ImplementsJobHandler(handlerType) || HasIdempotentAttribute(handlerType))
            return;

        if (context.SemanticModel.GetSymbolInfo(invocation, context.CancellationToken).Symbol is not IMethodSymbol callee)
            return;
        if (!TryDescribeSideEffect(callee, out var callDescription))
            return;

        context.ReportDiagnostic(Diagnostic.Create(
            Rule,
            invocation.GetLocation(),
            handlerType.Name,
            callDescription));
    }

    private static bool ImplementsJobHandler(INamedTypeSymbol type) =>
        type.AllInterfaces.Any(i =>
            i.IsGenericType &&
            i.OriginalDefinition.MetadataName == HandlerInterfaceMetadataName &&
            i.OriginalDefinition.ContainingNamespace.ToDisplayString() == HandlerInterfaceNamespace);

    private static bool HasIdempotentAttribute(INamedTypeSymbol type) =>
        type.GetAttributes().Any(a =>
            a.AttributeClass is { Name: IdempotentAttributeName } attribute &&
            attribute.ContainingNamespace.ToDisplayString() == HandlerInterfaceNamespace);

    /// <summary>
    /// Matches a fixed table of external side-effect APIs. Read-only calls (HttpClient.GetAsync,
    /// File.ReadAllText, DbCommand.ExecuteReader, ExecuteScalar) are intentionally not flagged.
    /// </summary>
    private static bool TryDescribeSideEffect(IMethodSymbol method, out string description)
    {
        description = string.Empty;
        var name = method.Name;

        for (var type = method.ContainingType; type is not null; type = type.BaseType)
        {
            var typeName = type.Name;
            var ns = type.ContainingNamespace.ToDisplayString();
            var isMatch = (ns, typeName) switch
            {
                ("System.Net.Http", "HttpClient") or ("System.Net.Http", "HttpMessageInvoker") =>
                    name is "Send" or "SendAsync" or "PostAsync" or "PutAsync" or "PatchAsync" or "DeleteAsync",
                ("System.IO", "File") =>
                    name is "Create" or "CreateText" or "Delete" or "Move" or "Copy" or "Replace" or "AppendText"
                        || name.StartsWith("WriteAll", StringComparison.Ordinal)
                        || name.StartsWith("AppendAll", StringComparison.Ordinal),
                ("System.IO", "Directory") =>
                    name is "CreateDirectory" or "Delete" or "Move",
                ("System.Data.Common", "DbCommand") =>
                    name is "ExecuteNonQuery" or "ExecuteNonQueryAsync",
                ("Microsoft.EntityFrameworkCore", "DbContext") =>
                    name is "SaveChanges" or "SaveChangesAsync",
                ("Dapper", "SqlMapper") =>
                    name is "Execute" or "ExecuteAsync",
                _ => false,
            };

            if (isMatch)
            {
                description = $"{typeName}.{name}";
                return true;
            }
        }

        return false;
    }
}
