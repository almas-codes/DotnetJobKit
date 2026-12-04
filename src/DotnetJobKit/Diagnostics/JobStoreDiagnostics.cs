namespace DotnetJobKit.Diagnostics;

/// <summary>
/// Optional hooks for integration tests and benchmark instrumentation.
/// </summary>
public static class JobStoreDiagnostics
{
    private static int _sqlCommandCount;

    public static int SqlCommandCount => Volatile.Read(ref _sqlCommandCount);

    public static void Reset() => Volatile.Write(ref _sqlCommandCount, 0);

    public static void RecordCommand() => Interlocked.Increment(ref _sqlCommandCount);
}
