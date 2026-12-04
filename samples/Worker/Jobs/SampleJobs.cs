using DotnetJobKit.Abstractions;
using DotnetJobKit.Handlers;

namespace WorkerSample.Jobs;

public sealed record ScheduledSampleJob(string Message);

public sealed partial class ScheduledSampleJobHandler(ILogger<ScheduledSampleJobHandler> logger) : IJobHandler<ScheduledSampleJob>
{
    public Task HandleAsync(ScheduledSampleJob job, JobContext context, CancellationToken cancellationToken)
    {
        LogScheduledFired(logger, job.Message);
        return Task.CompletedTask;
    }

    [LoggerMessage(Level = LogLevel.Information, Message = "Scheduled sample fired: {Message}")]
    private static partial void LogScheduledFired(ILogger logger, string message);
}

public sealed record SampleJob(string Message);

public sealed partial class SampleJobHandler(ILogger<SampleJobHandler> logger) : IJobHandler<SampleJob>
{
    public Task HandleAsync(SampleJob job, JobContext context, CancellationToken cancellationToken)
    {
        LogHandled(logger, context.JobId, context.AttemptCount, job.Message);
        return Task.CompletedTask;
    }

    [LoggerMessage(Level = LogLevel.Information, Message = "Handled job {JobId} attempt {Attempt}: {Message}")]
    private static partial void LogHandled(ILogger logger, Guid jobId, int attempt, string message);
}
