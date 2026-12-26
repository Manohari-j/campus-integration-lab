//using StatusConsumer;

var builder = Host.CreateApplicationBuilder(args);
builder.Services.AddHostedService<Worker>();
builder.Services.AddHostedService<CdcHistoryWorker>();

var host = builder.Build();
host.Run();
