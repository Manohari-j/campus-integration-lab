using System.Text;
using System.Text.Json;
using Confluent.Kafka;
using Dapper;
using Npgsql;

public class CdcHistoryWorker(ILogger<CdcHistoryWorker> log, IConfiguration config) : BackgroundService
{
    private const string Topic = "studentdb.public.students";
    private const string DlqTopic = "studentdb.public.students.dlq";

    protected override Task ExecuteAsync(CancellationToken ct) => Task.Run(() => Run(ct), ct);

    private async Task Run(CancellationToken ct)
    {
        // TODO: use the same config keys as Worker.cs
        var bootstrap = config["Kafka:BootstrapServers"] ?? "localhost:9092";
        var hrConn = config.GetConnectionString("Hr")!;

        using var consumer = new ConsumerBuilder<string, string>(new ConsumerConfig
        {
            BootstrapServers = bootstrap,
            GroupId = "history-consumer",
            AutoOffsetReset = AutoOffsetReset.Earliest,
            EnableAutoCommit = false
        }).Build();
        using var dlq = new ProducerBuilder<string, string>(new ProducerConfig
        {
            BootstrapServers = bootstrap, Acks = Acks.All
        }).Build();

        consumer.Subscribe(Topic);
        log.LogInformation("CDC history consumer started on {Topic}", Topic);

        while (!ct.IsCancellationRequested)
        {
            ConsumeResult<string, string>? r;
            try { r = consumer.Consume(ct); }
            catch (OperationCanceledException) { break; }
            if (r is null) continue;

            // Debezium sends a null-value tombstone after a delete; nothing to record
            if (r.Message.Value is null) { consumer.Commit(r); continue; }

            string? error = null;
            for (var attempt = 1; attempt <= 3; attempt++)
            {
                try { await Handle(r, hrConn); error = null; break; }
                catch (JsonException ex) { error = $"bad JSON: {ex.Message}"; break; } // permanent, no retry
                catch (Exception ex)
                {
                    error = ex.Message;
                    log.LogWarning("Attempt {A}/3 failed at offset {O}: {M}", attempt, r.Offset.Value, ex.Message);
                    await Task.Delay(TimeSpan.FromSeconds(attempt), ct);
                }
            }

            if (error is not null)
            {
                await dlq.ProduceAsync(DlqTopic, new Message<string, string>
                {
                    Key = r.Message.Key,
                    Value = r.Message.Value,
                    Headers = new Headers
                    {
                        { "error", Encoding.UTF8.GetBytes(error) },
                        { "source-topic", Encoding.UTF8.GetBytes(r.Topic) },
                        { "source-partition", Encoding.UTF8.GetBytes(r.Partition.Value.ToString()) },
                        { "source-offset", Encoding.UTF8.GetBytes(r.Offset.Value.ToString()) }
                    }
                }, ct);
                log.LogError("Dead-lettered offset {O}: {E}", r.Offset.Value, error);
            }
            consumer.Commit(r);   // commit only after handled or dead-lettered
        }
        consumer.Close();
    }

    private async Task Handle(ConsumeResult<string, string> r, string hrConn)
    {
        using var doc = JsonDocument.Parse(r.Message.Value);
        var root = doc.RootElement;

        // r = snapshot, c = insert, d = delete: only updates are status changes
        if (!root.TryGetProperty("op", out var op) || op.GetString() != "u") return;

        var after = root.GetProperty("after");
        string? oldStatus = null;
        if (root.TryGetProperty("before", out var before) && before.ValueKind == JsonValueKind.Object)
            oldStatus = before.GetProperty("status").GetString();
        else
            log.LogWarning("No 'before' image. Run: ALTER TABLE students REPLICA IDENTITY FULL;");

        var newStatus = after.GetProperty("status").GetString();
        if (oldStatus == newStatus) return;   // some other column changed

        var changedAt = DateTimeOffset.FromUnixTimeMilliseconds(
            root.GetProperty("source").GetProperty("ts_ms").GetInt64());

        await using var conn = new NpgsqlConnection(hrConn);
        var rows = await conn.ExecuteAsync(@"
            INSERT INTO student_status_history
              (kafka_partition, kafka_offset, student_id, email, old_status, new_status, changed_at)
            VALUES (@p, @o, @sid, @email, @old, @new, @at)
            ON CONFLICT (kafka_partition, kafka_offset) DO NOTHING",
            new
            {
                p = r.Partition.Value,
                o = r.Offset.Value,
                sid = after.GetProperty("student_id").GetInt32(),
                email = after.GetProperty("email").GetString(),
                old = oldStatus,
                @new = newStatus,
                at = changedAt
            });

        if (rows == 0) log.LogInformation("Duplicate at offset {O}, skipped", r.Offset.Value);
    }
}