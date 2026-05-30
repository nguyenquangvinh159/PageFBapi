using BackendApi.Services;
using BackendApi.Models;
using BackendApi.Data;
using Microsoft.EntityFrameworkCore;
using Polly;
using Polly.Extensions.Http;

var builder = WebApplication.CreateBuilder(args);

// Add services to the container.
builder.Services.AddControllers();

builder.Services.Configure<FacebookClientOptions>(
    builder.Configuration.GetSection("Facebook"));

builder.Services.AddHttpClient<IFacebookApiClient, FacebookApiClient>(client =>
{
    var baseUrl = builder.Configuration["Facebook:BaseUrl"]
                  ?? "https://graph.facebook.com/v19.0/";
    if (!baseUrl.EndsWith("/")) baseUrl += "/";
    client.BaseAddress = new Uri(baseUrl);
})
.AddPolicyHandler(GetCircuitBreakerPolicy());

builder.Services.AddDbContext<BackendDbContext>(opts =>
    opts.UseNpgsql(builder.Configuration.GetConnectionString("Postgres")));

// Đăng ký Background Service lắng nghe Kafka
builder.Services.AddHostedService<ReplyCommandConsumerService>();

// Learn more about configuring OpenAPI at https://aka.ms/aspnet/openapi
builder.Services.AddOpenApi();

var app = builder.Build();

// Tự động tạo database nếu chưa có (Dùng cho môi trường Dev)
using (var scope = app.Services.CreateScope())
{
    var db = scope.ServiceProvider.GetRequiredService<BackendDbContext>();
    db.Database.EnsureCreated();
}

// Configure the HTTP request pipeline.
if (app.Environment.IsDevelopment())
{
    app.MapOpenApi();
}

app.UseHttpsRedirection();

app.MapControllers();

app.Run();

static IAsyncPolicy<HttpResponseMessage> GetCircuitBreakerPolicy()
{
    return HttpPolicyExtensions
        .HandleTransientHttpError()
        .CircuitBreakerAsync(5, TimeSpan.FromSeconds(30));
}
