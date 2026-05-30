using Confluent.Kafka;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using System.Threading;
using System.Threading.Tasks;
using System;
using System.Text.Json.Nodes;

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

            using var consumer = new ConsumerBuilder<string, string>(config).Build();
            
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

                        // Khởi tạo Scope để lấy DbContext và FacebookApiClient
                        using var scope = _serviceProvider.CreateScope();
                        var dbContext = scope.ServiceProvider.GetRequiredService<BackendApi.Data.BackendDbContext>();
                        var fbClient = scope.ServiceProvider.GetRequiredService<IFacebookApiClient>();

                        // Parse JSON payload
                        string eventId = cr.Message.Key; // Có thể lấy từ Key
                        string action = "auto_reply";
                        string commentId = "";
                        string pageId = "";
                        string message = "";

                        try 
                        {
                            var json = JsonNode.Parse(cr.Message.Value);
                            if (json != null)
                            {
                                eventId = json["EventId"]?.GetValue<string>() ?? eventId;
                                action = json["Action"]?.GetValue<string>() ?? action;
                                commentId = json["CommentId"]?.GetValue<string>() ?? "";
                                pageId = json["PageId"]?.GetValue<string>() ?? "";
                                message = json["Message"]?.GetValue<string>() ?? "";
                            }
                        }
                        catch (Exception parseEx)
                        {
                            _logger.LogError(parseEx, "Lỗi khi parse JSON: {Payload}", cr.Message.Value);
                            consumer.Commit(cr);
                            continue; // Bỏ qua message không hợp lệ
                        }

                        if (string.IsNullOrEmpty(eventId))
                        {
                            eventId = Guid.NewGuid().ToString(); // Fallback nếu không có ID
                        }

                        // 1. Check Idempotency Key trong Database
                        var existingRecord = await dbContext.IdempotencyRecords.FindAsync(new object[] { eventId }, stoppingToken);
                        if (existingRecord != null && existingRecord.Status == "SUCCESS")
                        {
                            _logger.LogWarning($"[Idempotency] Message {eventId} đã được xử lý thành công trước đó. Bỏ qua.");
                            consumer.Commit(cr);
                            continue;
                        }

                        // 2. Lưu trạng thái PENDING trước khi gọi Facebook
                        if (existingRecord == null)
                        {
                            existingRecord = new BackendApi.Data.IdempotencyRecord { EventId = eventId, Status = "PENDING" };
                            dbContext.IdempotencyRecords.Add(existingRecord);
                            await dbContext.SaveChangesAsync(stoppingToken);
                        }

                        // 3. Gọi Facebook Graph API
                        try
                        {
                            _logger.LogInformation($"=> Đang thực hiện {action} cho Event {eventId}...");

                            if (action == "hide_comment" && !string.IsNullOrEmpty(commentId))
                            {
                                await fbClient.HideCommentAsync(commentId, stoppingToken);
                            }
                            else if (action == "block_user" && !string.IsNullOrEmpty(pageId) && !string.IsNullOrEmpty(message))
                            {
                                await fbClient.BlockUserAsync(pageId, message, stoppingToken);
                            }
                            else if (action == "auto_reply" && !string.IsNullOrEmpty(commentId))
                            {
                                await fbClient.ReplyToCommentAsync(commentId, message, stoppingToken);
                            }
                            else
                            {
                                _logger.LogWarning("Action {Action} không hợp lệ hoặc thiếu dữ liệu. Bỏ qua.", action);
                            }

                            // 4. Nếu thành công -> Cập nhật Status = SUCCESS -> Commit offset.
                            existingRecord.Status = "SUCCESS";
                            await dbContext.SaveChangesAsync(stoppingToken);
                            
                            _logger.LogInformation($"[OK] Đã gửi Facebook thành công. Cập nhật DB và Commit Kafka offset.");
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
                            using var producer = new ProducerBuilder<string, string>(producerConfig).Build();
                            
                            await producer.ProduceAsync("send_failed", new Message<string, string> 
                            { 
                                Key = eventId, 
                                Value = cr.Message.Value 
                            }, stoppingToken);
                            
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
