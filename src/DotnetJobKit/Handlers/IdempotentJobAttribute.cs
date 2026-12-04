namespace DotnetJobKit.Handlers;

/// <summary>
/// Declares that re-running a job handler is safe. Delivery is at-least-once, so a handler
/// can run more than once for the same job (lease expiry, crash after side effect, retry).
/// Applying this attribute tells readers and the DotnetJobKit.Analyzers package (DJK0001)
/// that the handler's external side effects are idempotent (deduplicated by key, upsert, etc.).
/// The runtime does not read this attribute; it has no effect on execution.
/// </summary>
[AttributeUsage(AttributeTargets.Class, Inherited = false, AllowMultiple = false)]
public sealed class IdempotentJobAttribute : Attribute
{
}
