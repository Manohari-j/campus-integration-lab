using System.Text;
using System.Text.Json;
using Confluent.Kafka;
using Dapper;
using Npgsql;

public class Worker(ILogger<Worker> logger, IConfiguration config) : BackgroundService
{
    private const string Topic = "student.status.changed";
    private const string DlqTopic = "student.status.changed.dlq";
    private const int MaxAttempts = 3;
    private static readonly JsonSerializerOptions Json = new(JsonSerializerDefaults.Web);

    protected override Task ExecuteAsync(CancellationToken stoppingToken)
        => Task.Run(() => RunAsync(stoppingToken), stoppingToken);

    private async Task RunAsync(CancellationToken ct)
    {
        var bootstrap = config["Kafka:BootstrapServers"] ?? "localhost:9092";
        var hrCs = config.GetConnectionString("Hr")
            ?? throw new InvalidOperationException("Missing ConnectionStrings:Hr");

        using var consumer = new ConsumerBuilder<string, string>(new ConsumerConfig
        {
            BootstrapServers = bootstrap,
            GroupId = "audit-consumer",
            AutoOffsetReset = AutoOffsetReset.Earliest,
            EnableAutoCommit = false            // we commit only after the message is handled
        }).Build();
        using var dlq = new ProducerBuilder<string, string>(
            new ProducerConfig { BootstrapServers = bootstrap }).Build();

        consumer.Subscribe(Topic);
        logger.LogInformation("Listening on {Topic}", Topic);

        try
        {
            while (!ct.IsCancellationRequested)
            {
                ConsumeResult<string, string> result;
                try { result = consumer.Consume(ct); }
                catch (ConsumeException ex) { logger.LogError(ex, "Consume error"); continue; }

                var error = await ProcessWithRetryAsync(result.Message.Value, hrCs, ct);
                if (error is not null)
                {
                    await SendToDlqAsync(dlq, result, error, ct);
                    logger.LogWarning("Sent offset {Offset} to DLQ: {Error}", result.Offset.Value, error);
                }
                consumer.Commit(result);
            }
        }
        catch (OperationCanceledException) { }
        finally { consumer.Close(); }
    }

    // Returns null on success, or an error message if the event must go to the DLQ.
    private async Task<string?> ProcessWithRetryAsync(string value, string hrCs, CancellationToken ct)
    {
        string? lastError = null;
        for (var attempt = 1; attempt <= MaxAttempts; attempt++)
        {
            try
            {
                var evt = JsonSerializer.Deserialize<StatusChangedEvent>(value, Json);
                if (evt is null || evt.EventId == Guid.Empty)
                    return "Invalid event: missing eventId";          // permanent, no retry

                await using var conn = new NpgsqlConnection(hrCs);
                var inserted = await conn.ExecuteAsync(
                    @"INSERT INTO student_status_audit
                        (event_id, student_id, email, old_status, new_status, occurred_at)
                      VALUES (@eventId, @studentId, @email, @oldStatus, @newStatus, @occurredAt)
                      ON CONFLICT (event_id) DO NOTHING",
                    new
                    {
                        eventId = evt.EventId, studentId = evt.StudentId, email = evt.Email,
                        oldStatus = evt.OldStatus, newStatus = evt.NewStatus,
                        occurredAt = evt.OccurredAt.UtcDateTime
                    });

                if (inserted == 1) logger.LogInformation("Recorded event {EventId}", evt.EventId);
                else logger.LogInformation("Duplicate event {EventId} ignored", evt.EventId);
                return null;
            }
            catch (JsonException ex) { return $"Bad JSON: {ex.Message}"; }   // permanent, no retry
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                lastError = ex.Message;
                logger.LogWarning(ex, "Attempt {Attempt}/{Max} failed", attempt, MaxAttempts);
                await Task.Delay(TimeSpan.FromSeconds(attempt), ct);
            }
        }
        return $"Failed after {MaxAttempts} attempts: {lastError}";
    }

    private static Task SendToDlqAsync(IProducer<string, string> dlq,
        ConsumeResult<string, string> src, string error, CancellationToken ct)
    {
        var headers = new Headers
        {
            { "error", Encoding.UTF8.GetBytes(error) },
            { "source-topic", Encoding.UTF8.GetBytes(src.Topic) },
            { "source-partition", Encoding.UTF8.GetBytes(src.Partition.Value.ToString()) },
            { "source-offset", Encoding.UTF8.GetBytes(src.Offset.Value.ToString()) }
        };
        return dlq.ProduceAsync(DlqTopic,
            new Message<string, string> { Key = src.Message.Key, Value = src.Message.Value, Headers = headers }, ct);
    }
}

public record StatusChangedEvent(Guid EventId, int StudentId, string Email, string OldStatus, string NewStatus, DateTimeOffset OccurredAt);