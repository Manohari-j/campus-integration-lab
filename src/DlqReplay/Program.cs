using System.Text;
using Confluent.Kafka;

var replay = args.Contains("--replay");
var dlqTopic = args.FirstOrDefault(a => !a.StartsWith("--")) ?? "student.status.changed.dlq";
const string bootstrap = "localhost:9092";

using var consumer = new ConsumerBuilder<string, string>(new ConsumerConfig
{
    BootstrapServers = bootstrap,
    GroupId = "dlq-replay",
    AutoOffsetReset = AutoOffsetReset.Earliest,
    EnableAutoCommit = false
}).Build();
using var producer = new ProducerBuilder<string, string>(new ProducerConfig
{
    BootstrapServers = bootstrap, Acks = Acks.All, EnableIdempotence = true
}).Build();

consumer.Subscribe(dlqTopic);

// Snapshot the end of the DLQ now. Messages that fail again and bounce back
// land after this offset, so we never loop on poison messages.
var end = consumer.QueryWatermarkOffsets(new TopicPartition(dlqTopic, 0), TimeSpan.FromSeconds(10)).High.Value;
Console.WriteLine($"{(replay ? "REPLAY" : "DRY RUN")} on {dlqTopic}, processing offsets below {end}");

string? Header(Message<string, string> m, string name) =>
    m.Headers.TryGetLastBytes(name, out var b) ? Encoding.UTF8.GetString(b) : null;

int count = 0;
while (true)
{
    var r = consumer.Consume(TimeSpan.FromSeconds(10));
    if (r is null || r.Offset.Value >= end) break;

    var target = Header(r.Message, "source-topic");
    Console.WriteLine($"[{r.Offset.Value}] key={r.Message.Key} -> {target} | error: {Header(r.Message, "error")}");

    if (replay)
    {
        if (target is null) { Console.WriteLine("   skipped: no source-topic header"); continue; }
        await producer.ProduceAsync(target, new Message<string, string>
        {
            Key = r.Message.Key,
            Value = r.Message.Value,
            Headers = new Headers { { "replayed-from-dlq", Encoding.UTF8.GetBytes(DateTime.UtcNow.ToString("o")) } }
        });
        consumer.Commit(r);
        Console.WriteLine("   replayed");
    }
    count++;
}
Console.WriteLine($"Done. {count} message(s) {(replay ? "replayed" : "listed, nothing changed")}.");
consumer.Close();