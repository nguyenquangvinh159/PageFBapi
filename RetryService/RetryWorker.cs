using Confluent.Kafka;
using System.Text.Json.Nodes;

namespace RetryService
{
    public class RetryWorker : BackgroundService
    {
        private readonly ILogger<RetryWorker> _logger;
        private readonly IConfiguration _config;

        public RetryWorker(ILogger<RetryWorker> logger, IConfiguration config)
        {
            _logger = logger;
            _config = config;
        }

        protected override async Task ExecuteAsync(CancellationToken stoppingToken)
        {
            var bootstrapServers = _config["Kafka:BootstrapServers"];
            var groupId = _config["Kafka:ConsumerGroupId"] ?? "retry-service-group";
            var sourceTopic = _config["Kafka:SourceTopic"] ?? "send_failed";
            var destTopic = _config["Kafka:DestinationTopic"] ?? "send_retry";
            var dlqTopic = _config["Kafka:DeadLetterTopic"] ?? "dead_letter";
            var maxRetries = _config.GetValue<int>("Kafka:MaxRetries", 3);
            var baseDelaySeconds = _config.GetValue<int>("Kafka:BaseDelaySeconds", 1);

            var consumerConfig = new ConsumerConfig
            {
                BootstrapServers = bootstrapServers,
                GroupId = groupId,
                AutoOffsetReset = AutoOffsetReset.Earliest,
                EnableAutoCommit = false // Manual commit after success
            };

            var producerConfig = new ProducerConfig
            {
                BootstrapServers = bootstrapServers,
                EnableIdempotence = true,
                Acks = Acks.All
            };

            using var consumer = new ConsumerBuilder<string, string>(consumerConfig).Build();
            using var producer = new ProducerBuilder<string, string>(producerConfig).Build();

            consumer.Subscribe(sourceTopic);

            _logger.LogInformation("RetryService đã sẵn sàng! Đang lắng nghe từ '{Source}'...", sourceTopic);

            try
            {
                while (!stoppingToken.IsCancellationRequested)
                {
                    try
                    {
                        var cr = consumer.Consume(stoppingToken);

                        if (cr?.Message?.Value != null)
                        {
                            await ProcessMessageAsync(cr, producer, destTopic, dlqTopic, maxRetries, baseDelaySeconds, stoppingToken);
                            consumer.Commit(cr);
                        }
                    }
                    catch (ConsumeException ex)
                    {
                        _logger.LogError(ex, "Lỗi khi consume từ Kafka");
                    }
                }
            }
            catch (OperationCanceledException)
            {
                _logger.LogInformation("RetryService đang tắt...");
            }
            finally
            {
                consumer.Close();
            }
        }

        private async Task ProcessMessageAsync(
            ConsumeResult<string, string> cr,
            IProducer<string, string> producer,
            string destTopic,
            string dlqTopic,
            int maxRetries,
            int baseDelaySeconds,
            CancellationToken stoppingToken)
        {
            string rawMessage = cr.Message.Value;
            JsonNode? jsonNode = null;
            int retryCount = 0;
            string commandId = cr.Message.Key ?? "UNKNOWN";

            try
            {
                jsonNode = JsonNode.Parse(rawMessage);
                if (jsonNode != null)
                {
                    if (jsonNode["retry_count"] != null)
                    {
                        retryCount = jsonNode["retry_count"]!.GetValue<int>();
                    }
                    if (jsonNode["command_id"] != null)
                    {
                        commandId = jsonNode["command_id"]!.GetValue<string>();
                    }
                }
            }
            catch (Exception ex)
            {
                _logger.LogWarning(ex, "Không thể parse JSON, sẽ thử xử lý như text thường.");
            }

            if (retryCount >= maxRetries)
            {
                _logger.LogCritical("Message (CommandId={CommandId}) đã vượt quá số lần retry tối đa ({MaxRetries}). Đang đẩy sang DLQ '{DLQ}'", commandId, maxRetries, dlqTopic);
                
                if (jsonNode != null)
                {
                    jsonNode["failed_at"] = DateTime.UtcNow.ToString("O");
                    jsonNode["final_error"] = $"Vượt quá giới hạn retry tối đa ({maxRetries} lần)";
                    jsonNode["original_topic"] = cr.Topic;
                    rawMessage = jsonNode.ToJsonString();
                }

                await producer.ProduceAsync(dlqTopic, new Message<string, string>
                {
                    Key = cr.Message.Key,
                    Value = rawMessage
                }, stoppingToken);
            }
            else
            {
                // Tính delay: base_delay * 2^retry_count (1s, 2s, 4s...)
                int delaySeconds = baseDelaySeconds * (1 << retryCount);
                _logger.LogWarning("Message (CommandId={CommandId}) thất bại lần {RetryCount}. Đợi {DelaySeconds} giây trước khi retry...", commandId, retryCount + 1, delaySeconds);

                await Task.Delay(TimeSpan.FromSeconds(delaySeconds), stoppingToken);

                if (jsonNode != null)
                {
                    jsonNode["retry_count"] = retryCount + 1;
                    jsonNode["next_retry_at"] = DateTime.UtcNow.AddSeconds(delaySeconds).ToString("O");
                    rawMessage = jsonNode.ToJsonString();
                }

                await producer.ProduceAsync(destTopic, new Message<string, string>
                {
                    Key = cr.Message.Key,
                    Value = rawMessage
                }, stoppingToken);

                _logger.LogInformation("Đã đẩy lại message (CommandId={CommandId}) sang topic '{Dest}'.", commandId, destTopic);
            }
        }
    }
}
