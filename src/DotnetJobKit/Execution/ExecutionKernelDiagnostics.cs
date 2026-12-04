namespace DotnetJobKit.Execution;

/// <summary>
/// Process-wide execution counters for diagnostics, tests and perf runners.
/// Counters are read through properties; only the kernel mutates them.
/// </summary>
public static class ExecutionKernelDiagnostics
{
    private static long _deadlineEventsScheduled;
    private static long _deadlineEventsProcessed;
    private static long _staleDeadlineEventsDiscarded;
    private static long _schedulerWakeups;
    private static long _maintenanceBatches;
    private static long _maintenanceJobs;

    public static long DeadlineEventsScheduled => Volatile.Read(ref _deadlineEventsScheduled);
    public static long DeadlineEventsProcessed => Volatile.Read(ref _deadlineEventsProcessed);
    public static long StaleDeadlineEventsDiscarded => Volatile.Read(ref _staleDeadlineEventsDiscarded);
    public static long SchedulerWakeups => Volatile.Read(ref _schedulerWakeups);
    public static long MaintenanceBatches => Volatile.Read(ref _maintenanceBatches);
    public static long MaintenanceJobs => Volatile.Read(ref _maintenanceJobs);

    internal static void RecordDeadlineEventScheduled() => Interlocked.Increment(ref _deadlineEventsScheduled);
    internal static void RecordDeadlineEventProcessed() => Interlocked.Increment(ref _deadlineEventsProcessed);
    internal static void RecordStaleDeadlineEventDiscarded() => Interlocked.Increment(ref _staleDeadlineEventsDiscarded);
    internal static void RecordSchedulerWakeup() => Interlocked.Increment(ref _schedulerWakeups);
    internal static void RecordMaintenanceBatch() => Interlocked.Increment(ref _maintenanceBatches);
    internal static void RecordMaintenanceJobs(long count) => Interlocked.Add(ref _maintenanceJobs, count);

    public static void Reset()
    {
        Volatile.Write(ref _deadlineEventsScheduled, 0);
        Volatile.Write(ref _deadlineEventsProcessed, 0);
        Volatile.Write(ref _staleDeadlineEventsDiscarded, 0);
        Volatile.Write(ref _schedulerWakeups, 0);
        Volatile.Write(ref _maintenanceBatches, 0);
        Volatile.Write(ref _maintenanceJobs, 0);
    }
}
