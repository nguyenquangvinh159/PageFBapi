using Confluent.Kafka;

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
            var groupId = _config["Kafka:ConsumerGroupId"];
            var sourceTopic = _config["Kafka:SourceTopic"] ?? "send_failed";
            var destTopic = _config["Kafka:DestinationTopic"] ?? "send_retry";
            var delayMs = _config.GetValue<int>("Kafka:DelayMilliseconds", 30000);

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

            _logger.LogInformation("RetryService đã sẵn sàng! Đang lắng nghe rác từ '{Source}'...", sourceTopic);

            try
            {
                while (!stoppingToken.IsCancellationRequested)
                {
                    try
                    {
                        var consumeResult = consumer.Consume(stoppingToken);

                        if (consumeResult?.Message?.Value != null)
                        {
                            _logger.LogWarning("Phát hiện 1 tin nhắn lỗi! Đang ấp tin nhắn này {DelaySeconds} giây trước khi retry...", delayMs / 1000);
                            
                            // Delay blocking the consumer processing
                            await Task.Delay(delayMs, stoppingToken);

                            // Bắn lại vào topic send_retry
                            await producer.ProduceAsync(destTopic, new Message<string, string>
                            {
                                Key = consumeResult.Message.Key,
                                Value = consumeResult.Message.Value
                            }, stoppingToken);

                            _logger.LogInformation("Đã đẩy thành công tin nhắn (Key={Key}) sang topic '{Dest}'.", consumeResult.Message.Key, destTopic);

                            // Commit offset
                            consumer.Commit(consumeResult);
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
    }
}
