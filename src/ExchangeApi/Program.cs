using Dapper;
using Npgsql;

var builder = WebApplication.CreateBuilder(args); 
builder.Services.AddEndpointsApiExplorer();
builder.Services.AddSwaggerGen();
builder.Services.AddProblemDetails();

// Connection strings 
var studentCs = builder.Configuration.GetConnectionString("Student")
    ?? throw new InvalidOperationException("Missing ConnectionStrings:Student");
var hrCs = builder.Configuration.GetConnectionString("Hr")
    ?? throw new InvalidOperationException("Missing ConnectionStrings:Hr");


var app = builder.Build();
app.UseExceptionHandler();
app.UseStatusCodePages();
app.UseSwagger();
app.UseSwaggerUI();

app.MapGet("/health", () => Results.Ok(new { status = "healthy", time = DateTimeOffset.UtcNow }));

var v1 = app.MapGroup("/api/v1");

// Students, with paging
v1.MapGet("/students", async (int page = 1, int pageSize = 20) =>
{
    if (page < 1 || pageSize < 1 || pageSize > 100)
        return Results.Problem(title: "Invalid paging",
            detail: "page must be >= 1 and pageSize must be between 1 and 100.", statusCode: 400);

    await using var conn = new NpgsqlConnection(studentCs);
    var rows = await conn.QueryAsync<StudentDto>(
        @"SELECT student_id AS Id, first_name AS FirstName, last_name AS LastName,
                 email AS Email, major AS Major, status AS Status
          FROM students ORDER BY student_id
          LIMIT @pageSize OFFSET @offset",
        new { pageSize, offset = (page - 1) * pageSize });
    return Results.Ok(rows);
});

v1.MapGet("/students/{id:int}", async (int id) =>
{
    await using var conn = new NpgsqlConnection(studentCs);
    var row = await conn.QuerySingleOrDefaultAsync<StudentDto>(
        @"SELECT student_id AS Id, first_name AS FirstName, last_name AS LastName,
                 email AS Email, major AS Major, status AS Status
          FROM students WHERE student_id = @id", new { id });
    return row is null
        ? Results.Problem(title: "Student not found", statusCode: 404)
        : Results.Ok(row);
});

// The mapping endpoint: one clean "person" built from two different systems
v1.MapGet("/people/{email}", async (string email) =>
{
    await using var sc = new NpgsqlConnection(studentCs);
    await using var hc = new NpgsqlConnection(hrCs);

    var student = await sc.QuerySingleOrDefaultAsync<StudentDto>(
        @"SELECT student_id AS Id, first_name AS FirstName, last_name AS LastName,
                 email AS Email, major AS Major, status AS Status
          FROM students WHERE lower(email) = lower(@email)", new { email });

    var emp = await hc.QuerySingleOrDefaultAsync<EmployeeRow>(
        @"SELECT emp_no AS EmpNo, full_name AS FullName, work_email AS WorkEmail,
                 department AS Department, emp_type AS EmpType,
                 to_char(hire_date, 'YYYY-MM-DD') AS HireDate
          FROM employees WHERE lower(work_email) = lower(@email)", new { email });

    if (student is null && emp is null)
        return Results.Problem(title: "Person not found",
            detail: $"No student or employee record for {email}.", statusCode: 404);

    return Results.Ok(Mapper.ToPerson(email, student, emp));
});

app.Run();

// ---- Contracts (what API consumers see) ----
public record StudentDto(int Id, string FirstName, string LastName, string Email, string? Major, string Status);
public record EmployeeRow(int EmpNo, string FullName, string WorkEmail, string? Department, string EmpType, string HireDate);
public record StudentInfo(int StudentId, string? Major, string Status);
public record EmploymentInfo(int EmployeeNumber, string? Department, string Type, string HireDate);
public record PersonDto(string Email, string FirstName, string LastName, List<string> Roles,
                        StudentInfo? Student, EmploymentInfo? Employment);

// ---- Mapping logic lives in one place ----
public static class Mapper
{
    public static PersonDto ToPerson(string email, StudentDto? s, EmployeeRow? e)
    {
        var roles = new List<string>();
        string first, last;

        if (s is not null) { roles.Add("STUDENT"); (first, last) = (s.FirstName, s.LastName); }
        else               { (first, last) = SplitName(e!.FullName); }

        if (e is not null) roles.Add(e.EmpType);

        return new PersonDto(
            email.ToLowerInvariant(), first, last, roles,
            s is null ? null : new StudentInfo(s.Id, s.Major, s.Status),
            e is null ? null : new EmploymentInfo(e.EmpNo, e.Department, e.EmpType, e.HireDate));
    }

    // HR stores one "full_name" field; the contract needs first and last
    public static (string First, string Last) SplitName(string fullName)
    {
        var parts = fullName.Trim().Split(' ', 2, StringSplitOptions.RemoveEmptyEntries);
        return parts.Length switch { 0 => ("", ""), 1 => (parts[0], ""), _ => (parts[0], parts[1]) };
    }
}