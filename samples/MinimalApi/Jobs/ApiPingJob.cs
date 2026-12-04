using DotnetJobKit.Abstractions;
using DotnetJobKit.Handlers;

namespace MinimalApiSample.Jobs;

public sealed record ApiPingJob(string Message);

public sealed partial class ApiPingJobHandler(ILogger<ApiPingJobHandler> logger) : IJobHandler<ApiPingJob>
{
    public Task HandleAsync(ApiPingJob job, JobContext context, CancellationToken cancellationToken)
    {
        LogPing(logger, context.JobId, job.Message);
        return Task.CompletedTask;
    }

    [LoggerMessage(Level = LogLevel.Information, Message = "API ping job {JobId}: {Message}")]
    private static partial void LogPing(ILogger logger, Guid jobId, string message);
}
