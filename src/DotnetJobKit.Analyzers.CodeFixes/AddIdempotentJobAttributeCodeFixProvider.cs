using System;
using System.Collections.Immutable;
using System.Composition;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.CodeActions;
using Microsoft.CodeAnalysis.CodeFixes;
using Microsoft.CodeAnalysis.CSharp;
using Microsoft.CodeAnalysis.CSharp.Syntax;
using Microsoft.CodeAnalysis.Text;

namespace DotnetJobKit.Analyzers.CodeFixes;

/// <summary>DJK0001 fix: adds <c>[global::DotnetJobKit.Handlers.IdempotentJob]</c> to the handler class.</summary>
[ExportCodeFixProvider(LanguageNames.CSharp, Name = nameof(AddIdempotentJobAttributeCodeFixProvider)), Shared]
public sealed class AddIdempotentJobAttributeCodeFixProvider : CodeFixProvider
{
    private const string AttributeName = "global::DotnetJobKit.Handlers.IdempotentJobAttribute";

    public override ImmutableArray<string> FixableDiagnosticIds { get; } =
        ImmutableArray.Create(IdempotentJobHandlerAnalyzer.DiagnosticId);

    public override FixAllProvider GetFixAllProvider() => WellKnownFixAllProviders.BatchFixer;

    public override async Task RegisterCodeFixesAsync(CodeFixContext context)
    {
        var root = await context.Document.GetSyntaxRootAsync(context.CancellationToken).ConfigureAwait(false);
        if (root is null)
            return;

        foreach (var diagnostic in context.Diagnostics)
        {
            // The diagnostic sits on the invocation; the handler is the enclosing class.
            var handler = FindHandlerDeclaration(root, diagnostic.Location.SourceSpan);
            if (handler is null)
                continue;

            var identifierSpan = handler.Identifier.Span;
            context.RegisterCodeFix(
                CodeAction.Create(
                    "Mark handler as [IdempotentJob]",
                    ct => AddAttributeAsync(context.Document, identifierSpan, ct),
                    equivalenceKey: IdempotentJobHandlerAnalyzer.DiagnosticId),
                diagnostic);
        }
    }

    private static TypeDeclarationSyntax? FindHandlerDeclaration(SyntaxNode root, TextSpan span) =>
        root.FindNode(span, getInnermostNodeForTie: true)
            .AncestorsAndSelf()
            .OfType<TypeDeclarationSyntax>()
            .FirstOrDefault();

    private static async Task<Document> AddAttributeAsync(Document document, TextSpan identifierSpan, CancellationToken cancellationToken)
    {
        var root = await document.GetSyntaxRootAsync(cancellationToken).ConfigureAwait(false);
        if (root is null)
            return document;

        var declaration = root.FindNode(identifierSpan, getInnermostNodeForTie: true)
            .AncestorsAndSelf()
            .OfType<TypeDeclarationSyntax>()
            .First();

        var text = await document.GetTextAsync(cancellationToken).ConfigureAwait(false);
        var newLine = text.ToString().Contains("\r\n", StringComparison.Ordinal)
            ? SyntaxFactory.ElasticCarriageReturnLineFeed
            : SyntaxFactory.ElasticLineFeed;

        // Leading trivia (indentation, comments) moves to the new attribute list so the declaration keeps its layout.
        var attributeList = SyntaxFactory.AttributeList(
                SyntaxFactory.SingletonSeparatedList(
                    SyntaxFactory.Attribute(SyntaxFactory.ParseName(AttributeName))))
            .WithLeadingTrivia(declaration.GetLeadingTrivia())
            .WithTrailingTrivia(newLine);

        var updated = declaration
            .WithoutLeadingTrivia()
            .WithAttributeLists(declaration.AttributeLists.Insert(0, attributeList));

        return document.WithSyntaxRoot(root.ReplaceNode(declaration, updated));
    }
}
