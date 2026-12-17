using Dapper;
using Npgsql;

var builder = WebApplication.CreateBuilder(args);
builder.Services.AddEndpointsApiExplorer();
builder.Services.AddSwaggerGen();

// Connection strings (local lab only). Move to user-secrets / env vars later.
var studentCs = builder.Configuration.GetConnectionString("Student")
    ?? "Host=localhost;Port=5433;Database=student;Username=lab;Password=lab_password_local_only";

var app = builder.Build();
app.UseSwagger();
app.UseSwaggerUI();

app.MapGet("/health", () => Results.Ok(new { status = "healthy", time = DateTimeOffset.UtcNow }));

// v1: expose students in a clean, system-neutral JSON contract
app.MapGet("/api/v1/students", async () =>
{
    await using var conn = new NpgsqlConnection(studentCs);
    var rows = await conn.QueryAsync<StudentDto>(
        @"SELECT student_id AS Id, first_name AS FirstName, last_name AS LastName,
                 email AS Email, major AS Major, status AS Status
          FROM students ORDER BY student_id");
    return Results.Ok(rows);
});

app.MapGet("/api/v1/students/{id:int}", async (int id) =>
{
    await using var conn = new NpgsqlConnection(studentCs);
    var row = await conn.QuerySingleOrDefaultAsync<StudentDto>(
        @"SELECT student_id AS Id, first_name AS FirstName, last_name AS LastName,
                 email AS Email, major AS Major, status AS Status
          FROM students WHERE student_id = @id", new { id });
    return row is null ? Results.NotFound() : Results.Ok(row);
});

app.Run();

public record StudentDto(int Id, string FirstName, string LastName, string Email, string? Major, string Status);
