using CoreService.Data;
using CoreService.Models;
using CoreService.Services;
using Microsoft.EntityFrameworkCore;
using Page_API.Models;

var builder = WebApplication.CreateBuilder(args);

// Add services to the container.

builder.Services.AddControllers();
// Learn more about configuring Swagger/OpenAPI at https://aka.ms/aspnetcore/swashbuckle
builder.Services.AddEndpointsApiExplorer();
builder.Services.AddSwaggerGen();

builder.Services.AddDbContext<CoreDbContext>(opts =>
    opts.UseNpgsql(builder.Configuration.GetConnectionString("Postgres")));

builder.Services.AddHttpClient("claude", c =>
{
    c.DefaultRequestHeaders.Add("x-api-key",
        builder.Configuration["Claude:ApiKey"]);
    c.DefaultRequestHeaders.Add("anthropic-version", "2023-06-01");
});

builder.Services.AddSingleton<SpamDetector>();
builder.Services.AddScoped<AiAnalyzer>();
builder.Services.AddScoped<DecisionEngine>();
builder.Services.AddScoped<ActionExecutor>();
builder.Services.AddSingleton<IFailedEventPublisher, FailedEventPublisher>();
builder.Services.AddSingleton<IReplyCommandPublisher, ReplyCommandPublisher>();
builder.Services.Configure<KafkaConsumerOptions>(
    builder.Configuration.GetSection("Kafka"));

builder.Services.AddHostedService<CoreEventConsumerService>();

var app = builder.Build();

// Tự động tạo database nếu chưa có (Dùng cho môi trường Dev)
using (var scope = app.Services.CreateScope())
{
    var db = scope.ServiceProvider.GetRequiredService<CoreDbContext>();
    db.Database.EnsureCreated();
}

// Configure the HTTP request pipeline.
if (app.Environment.IsDevelopment())
{
    app.UseSwagger();
    app.UseSwaggerUI();
}

app.UseHttpsRedirection();

app.UseAuthorization();

app.MapControllers();

app.Run();
