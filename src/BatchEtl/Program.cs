using Dapper;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.Hosting;
using Npgsql;

DefaultTypeMap.MatchNamesWithUnderscores = true;   // student_id -> StudentId

var cfg = Host.CreateApplicationBuilder(args).Configuration;
var studentCs = cfg.GetConnectionString("Student")!;
var hrCs = cfg.GetConnectionString("Hr")!;
var reportingCs = cfg.GetConnectionString("Reporting")!;

await using var rpt = new NpgsqlConnection(reportingCs);
await rpt.OpenAsync();

var runId = await rpt.ExecuteScalarAsync<int>(
    "INSERT INTO rpt.etl_run(status) VALUES ('RUNNING') RETURNING run_id");
Console.WriteLine($"ETL run {runId} started");

try
{
    // ---- EXTRACT ----
    List<StudentRow> students;
    await using (var c = new NpgsqlConnection(studentCs))
        students = (await c.QueryAsync<StudentRow>(
            "SELECT student_id, email, status FROM students")).ToList();

    List<HistoryRow> history;
    await using (var c = new NpgsqlConnection(hrCs))
        history = (await c.QueryAsync<HistoryRow>(
            "SELECT history_id, student_id, old_status, new_status, changed_at FROM student_status_history")).ToList();

    Console.WriteLine($"Extracted {students.Count} students, {history.Count} history rows");

    // ---- LOAD (raw) + TRANSFORM (SQL), all in one transaction ----
    int factsAdded;
    await using (var tx = await rpt.BeginTransactionAsync())
    {
        await rpt.ExecuteAsync("TRUNCATE staging.students, staging.status_history", transaction: tx);

        await rpt.ExecuteAsync(
            "INSERT INTO staging.students(student_id, email, status) VALUES (@StudentId, @Email, @Status)",
            students, tx);
        await rpt.ExecuteAsync(
            @"INSERT INTO staging.status_history(history_id, student_id, old_status, new_status, changed_at)
              VALUES (@HistoryId, @StudentId, @OldStatus, @NewStatus, @ChangedAt)",
            history, tx);

        await rpt.ExecuteAsync(@"
            INSERT INTO rpt.dim_student(student_id, email, current_status, updated_at)
            SELECT student_id, email, status, now() FROM staging.students
            ON CONFLICT (student_id) DO UPDATE
              SET email = EXCLUDED.email,
                  current_status = EXCLUDED.current_status,
                  updated_at = now()", transaction: tx);

        factsAdded = await rpt.ExecuteAsync(@"
            INSERT INTO rpt.fact_status_change(history_id, student_id, old_status, new_status, changed_at)
            SELECT history_id, student_id, old_status, new_status, changed_at FROM staging.status_history
            ON CONFLICT (history_id) DO NOTHING", transaction: tx);

        await tx.CommitAsync();
    }

    await rpt.ExecuteAsync(@"
        UPDATE rpt.etl_run
           SET status='SUCCESS', finished_at=now(),
               students_read=@s, history_read=@h, facts_added=@f
         WHERE run_id=@id",
        new { s = students.Count, h = history.Count, f = factsAdded, id = runId });

    Console.WriteLine($"SUCCESS: {factsAdded} new fact row(s)");

    // ---- Flat-file hand-off: summary CSV for another team ----
    Directory.CreateDirectory("output");
    var summary = await rpt.QueryAsync<(string new_status, long changes)>(
        "SELECT new_status, count(*) FROM rpt.fact_status_change GROUP BY new_status ORDER BY 1");
    var path = Path.Combine("output", $"status_summary_{DateTime.UtcNow:yyyyMMdd}.csv");
    await File.WriteAllLinesAsync(path,
        new[] { "new_status,changes" }.Concat(summary.Select(r => $"{r.new_status},{r.changes}")));
    Console.WriteLine($"Wrote {path}");
}
catch (Exception ex)
{
    // the transaction (if open) is rolled back, so reporting tables never see partial data
    await rpt.ExecuteAsync(
        "UPDATE rpt.etl_run SET status='FAILED', finished_at=now(), error=@e WHERE run_id=@id",
        new { e = ex.Message, id = runId });
    Console.Error.WriteLine($"FAILED: {ex.Message}");
    return 1;
}
return 0;

class StudentRow
{
    public int StudentId { get; set; }
    public string? Email { get; set; }
    public string? Status { get; set; }
}

class HistoryRow
{
    public int HistoryId { get; set; }
    public int StudentId { get; set; }
    public string? OldStatus { get; set; }
    public string? NewStatus { get; set; }
    public DateTime? ChangedAt { get; set; }
}