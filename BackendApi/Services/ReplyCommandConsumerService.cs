using Confluent.Kafka;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Configuration;
using System.Threading;
using System.Threading.Tasks;
using System;

namespace BackendApi.Services
{
    public class ReplyCommandConsumerService : BackgroundService
    {
        private readonly ILogger<ReplyCommandConsumerService> _logger;
        private readonly IConfiguration _configuration;

        private readonly IServiceProvider _serviceProvider;

        public ReplyCommandConsumerService(
            ILogger<ReplyCommandConsumerService> logger, 
            IConfiguration configuration,
            IServiceProvider serviceProvider)
        {
            _logger = logger;
            _configuration = configuration;
            _serviceProvider = serviceProvider;
        }

        protected override Task ExecuteAsync(CancellationToken stoppingToken)
        {
            // Chạy trong một Task riêng để không block luồng khởi động của API
            _ = Task.Run(() => ConsumeLoop(stoppingToken), stoppingToken);
            return Task.CompletedTask;
        }

        private async Task ConsumeLoop(CancellationToken stoppingToken)
        {
            var config = new ConsumerConfig
            {
                BootstrapServers = _configuration["Kafka:BootstrapServers"] ?? "localhost:9092",
                GroupId = "backend-api-group",
                AutoOffsetReset = AutoOffsetReset.Earliest,
                EnableAutoCommit = false // Tự quản lý việc commit offset sau khi xử lý thành công
            };

            using var consumer = new ConsumerBuilder<Ignore, string>(config).Build();
            
            // Subscribe vào 2 topic theo đúng yêu cầu đề bài
            consumer.Subscribe(new[] { "reply_commands", "send_retry" });

            _logger.LogInformation("Backend API bắt đầu lắng nghe các topic: reply_commands, send_retry");

            try
            {
                while (!stoppingToken.IsCancellationRequested)
                {
                    try
                    {
                        var cr = consumer.Consume(stoppingToken);
                        
                        _logger.LogInformation($"[Kafka Message] Topic: {cr.Topic} | Dữ liệu: {cr.Message.Value}");

                        // Khởi tạo Scope để lấy DbContext (vì DbContext là Scoped, Consumer là Singleton)
                        using var scope = _serviceProvider.CreateScope();
                        var dbContext = scope.ServiceProvider.GetRequiredService<BackendApi.Data.BackendDbContext>();

                        // GIẢ SỬ: Dữ liệu JSON có trường "EventId" làm khóa (idempotency key)
                        // TODO: Deserialize cr.Message.Value thành Object để lấy EventId thực tế
                        // Ở đây tạo tạm 1 EventId giả lập để test logic Database
                        string eventId = "GIẢ_LẬP_ID_" + cr.Offset.Value; 

                        // 1. Check Idempotency Key trong Database
                        var existingRecord = await dbContext.IdempotencyRecords.FindAsync(new object[] { eventId }, stoppingToken);
                        if (existingRecord != null && existingRecord.Status == "SUCCESS")
                        {
                            _logger.LogWarning($"[Idempotency] Message {eventId} đã được xử lý trước đó. Bỏ qua.");
                            consumer.Commit(cr);
                            continue;
                        }

                        // 2. Lưu trạng thái PENDING trước khi gọi Facebook (tùy chọn nhưng an toàn hơn)
                        if (existingRecord == null)
                        {
                            existingRecord = new BackendApi.Data.IdempotencyRecord { EventId = eventId, Status = "PENDING" };
                            dbContext.IdempotencyRecords.Add(existingRecord);
                            await dbContext.SaveChangesAsync(stoppingToken);
                        }

                        // 3. Nếu chưa có -> Gọi Facebook Graph API gửi reply.
                        try
                        {
                            // TODO: Gọi qua Facebook API ở đây
                            // throw new Exception("Giả lập lỗi gọi Facebook API bị timeout!"); 
                            _logger.LogInformation($"=> Đang gửi Reply cho Event {eventId}...");

                            // 4. Nếu thành công -> Cập nhật Status = SUCCESS -> Commit offset.
                            existingRecord.Status = "SUCCESS";
                            await dbContext.SaveChangesAsync(stoppingToken);
                            
                            _logger.LogInformation($"[OK] Đã gửi Facebook thành công. Đã lưu Idempotency Key. Commit Kafka offset.");
                            consumer.Commit(cr);
                        }
                        catch (Exception fbEx)
                        {
                            _logger.LogError($"[LỖI] Gọi Facebook thất bại cho Event {eventId}: {fbEx.Message}");
                            
                            // 5. Nếu thất bại -> Cập nhật Status = FAILED
                            existingRecord.Status = "FAILED";
                            await dbContext.SaveChangesAsync(stoppingToken);

                            // Bắn tin nhắn sang topic 'send_failed' để Retry Service xử lý
                            var producerConfig = new ProducerConfig { BootstrapServers = _configuration["Kafka:BootstrapServers"] ?? "localhost:9092" };
                            using var producer = new ProducerBuilder<Null, string>(producerConfig).Build();
                            
                            string failedMessagePayload = cr.Message.Value; // Ném nguyên cục JSON cũ sang cho Retry xử lý
                            
                            await producer.ProduceAsync("send_failed", new Message<Null, string> { Value = failedMessagePayload }, stoppingToken);
                            
                            _logger.LogWarning($"[RETRY] Đã đẩy message của Event {eventId} sang topic 'send_failed'. Commit offset để qua tin khác.");
                            
                            // Vẫn phải commit offset để Consumer không bị kẹt mãi ở tin nhắn lỗi này
                            consumer.Commit(cr);
                        }
                    }
                    catch (ConsumeException e)
                    {
                        _logger.LogError($"Lỗi khi lấy tin nhắn Kafka: {e.Error.Reason}");
                    }
                    catch (Exception ex)
                    {
                        _logger.LogError($"Lỗi hệ thống khi xử lý message: {ex.Message}");
                    }
                }
            }
            catch (OperationCanceledException)
            {
                // Background service đang bị tắt
                _logger.LogInformation("Đang đóng kết nối Kafka Consumer.");
            }
            finally
            {
                consumer.Close();
            }
        }
    }
}
