using Confluent.Kafka;
using CoreService.Data;
using CoreService.Models;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.Options;
using Page_API.Models;
using System.Text.Json;
using System.Threading.Channels;

namespace CoreService.Services
{
    public class CoreEventConsumerService : BackgroundService
    {
        // Số worker song song xử lý pipeline
        // Nếu AI call mất ~2s, 5 workers = ~2-3 events/s throughput
        private const int WorkerCount = 5;

        // Buffer channel: 1000 slot = đủ hấp thụ burst ngắn
        // Nếu channel đầy → Kafka consumer tự chờ (back-pressure)
        private const int ChannelCapacity = 1000;

        private readonly IServiceScopeFactory _scopeFactory;
        private readonly KafkaConsumerOptions _kafkaOpts;
        private readonly ILogger<CoreEventConsumerService> _logger;

        // Channel trung gian giữa Kafka thread và worker threads
        // Item: (ConsumeResult để commit sau, deserialized event)
        private Channel<ChannelItem> _channel = null!;

        // Track offset đã xử lý xong để commit đúng
        // Key: TopicPartition, Value: offset mới nhất đã xử lý xong
        private readonly System.Collections.Concurrent.ConcurrentDictionary
            <TopicPartition, Offset> _processedOffsets = new();

        public CoreEventConsumerService(
            IServiceScopeFactory scopeFactory,
            IOptions<KafkaConsumerOptions> kafkaOpts,
            ILogger<CoreEventConsumerService> logger)
        {
            _scopeFactory = scopeFactory;
            _kafkaOpts = kafkaOpts.Value;
            _logger = logger;
        }

        protected override async Task ExecuteAsync(CancellationToken stoppingToken)
        {
            if (!IsConfigValid())
            {
                _logger.LogWarning(
                    "CoreEventConsumerService disabled — Kafka config incomplete.");
                return;
            }

            // Khởi tạo bounded channel
            _channel = Channel.CreateBounded<ChannelItem>(new BoundedChannelOptions(ChannelCapacity)
            {
                FullMode = BoundedChannelFullMode.Wait, // block producer khi đầy
                SingleWriter = true,   // chỉ 1 Kafka thread ghi
                SingleReader = false   // nhiều worker đọc
            });

            // Chạy song song: 1 producer (Kafka) + N workers
            var producerTask = Task.Run(() => KafkaProducerLoop(stoppingToken), stoppingToken);

            var workerTasks = Enumerable.Range(0, WorkerCount)
                .Select(i => Task.Run(() => WorkerLoop(i, stoppingToken), stoppingToken))
                .ToArray();

            await Task.WhenAll(new[] { producerTask }.Concat(workerTasks));
        }

        // ── Kafka Producer Loop ───────────────────────────────────────────────
        // Chỉ làm 1 việc: đọc từ Kafka → ghi vào channel
        // Không xử lý gì thêm → không bao giờ bị slow

        private async Task KafkaProducerLoop(CancellationToken ct)
        {
            var config = BuildConsumerConfig();
            using var consumer = new ConsumerBuilder<string, string>(config).Build();
            consumer.Subscribe(_kafkaOpts.Topic);

            _logger.LogInformation(
                "Kafka consumer started. Topic={Topic} GroupId={GroupId} Workers={Workers}",
                _kafkaOpts.Topic, _kafkaOpts.GroupId, WorkerCount);

            try
            {
                while (!ct.IsCancellationRequested)
                {
                    ConsumeResult<string, string> result;

                    try
                    {
                        // Consume với timeout ngắn để kiểm tra CT thường xuyên
                        result = consumer.Consume(TimeSpan.FromMilliseconds(500));
                    }
                    catch (ConsumeException ex)
                    {
                        _logger.LogError(ex, "Kafka consume error — continuing.");
                        continue;
                    }

                    if (result?.Message?.Value is null) continue;

                    // Deserialize ngay tại đây để skip message lỗi sớm
                    NormalizedFacebookEvent? evt;
                    try
                    {
                        evt = JsonSerializer.Deserialize<NormalizedFacebookEvent>(
                            result.Message.Value,
                            new JsonSerializerOptions { PropertyNameCaseInsensitive = true });
                    }
                    catch (JsonException ex)
                    {
                        _logger.LogWarning(ex,
                            "Skipping malformed message at {Offset}.",
                            result.TopicPartitionOffset);
                        consumer.Commit(result); // commit để không stuck
                        continue;
                    }

                    if (evt is null || string.IsNullOrWhiteSpace(evt.EventId))
                    {
                        _logger.LogWarning(
                            "Skipping event with missing EventId at {Offset}.",
                            result.TopicPartitionOffset);
                        consumer.Commit(result);
                        continue;
                    }

                    // Ghi vào channel — await sẽ block nếu channel đầy (back-pressure)
                    // Điều này ổn: Kafka consumer chờ, KHÔNG mất event
                    await _channel.Writer.WriteAsync(new ChannelItem(result, evt), ct);
                }
            }
            catch (OperationCanceledException)
            {
                _logger.LogInformation("Kafka producer loop stopping.");
            }
            finally
            {
                _channel.Writer.Complete();
                consumer.Close();
                _logger.LogInformation("Kafka consumer closed.");
            }
        }

        // ── Worker Loop ───────────────────────────────────────────────────────
        // Mỗi worker đọc từ channel → chạy pipeline → commit offset

        private async Task WorkerLoop(int workerId, CancellationToken ct)
        {
            _logger.LogInformation("Worker {WorkerId} started.", workerId);

            await foreach (var item in _channel.Reader.ReadAllAsync(ct))
            {
                await ProcessWithStateTrackingAsync(
                    item.ConsumeResult, item.Event, workerId, ct);
            }

            _logger.LogInformation("Worker {WorkerId} stopped.", workerId);
        }

        // ── Pipeline chính ───────────────────────────────────────────────────

        private async Task ProcessWithStateTrackingAsync(
            ConsumeResult<string, string> kafkaResult,
            NormalizedFacebookEvent evt,
            int workerId,
            CancellationToken ct)
        {
            using var scope = _scopeFactory.CreateScope();
            var sp = scope.ServiceProvider;

            var db = sp.GetRequiredService<CoreDbContext>();
            var spamDetector = sp.GetRequiredService<SpamDetector>();
            var aiAnalyzer = sp.GetRequiredService<AiAnalyzer>();
            var decisionEngine = sp.GetRequiredService<DecisionEngine>();
            var actionExecutor = sp.GetRequiredService<ActionExecutor>();
            var failedPublisher = sp.GetRequiredService<IFailedEventPublisher>();

            // ── Chống xử lý trùng (idempotency) ─────────────────────────────
            var existing = await db.EventStates
                .AsNoTracking()
                .FirstOrDefaultAsync(e => e.EventId == evt.EventId, ct);

            if (existing?.Status == ProcessingStatus.Processed)
            {
                _logger.LogDebug(
                    "Duplicate event skipped. EventId={EventId}", evt.EventId);
                CommitOffset(kafkaResult);
                return;
            }

            // ── Tạo/cập nhật EventState → Received ──────────────────────────
            var state = existing ?? new EventState
            {
                EventId = evt.EventId,
                ActorId = evt.ActorId,
                PageId = evt.PageId,
                CommentId = evt.CommentId,
                ReceivedAt = DateTimeOffset.UtcNow
            };

            state.Status = ProcessingStatus.Processing;
            state.UpdatedAt = DateTimeOffset.UtcNow;

            if (existing is null)
                db.EventStates.Add(state);
            else
                db.EventStates.Update(state);

            await db.SaveChangesAsync(ct);

            _logger.LogInformation(
                "[W{WorkerId}] Processing EventId={EventId} CommentId={CommentId}",
                workerId, evt.EventId, evt.CommentId);

            try
            {
                // ── Step 1: Spam Detection ─────────────────────────────────
                var spamResult = spamDetector.Analyze(evt.Message);

                // ── Step 2: AI Analysis (chỉ gọi nếu chưa chắc là spam) ───
                // Nếu đã biết Harmful spam → skip AI để tiết kiệm thời gian
                AiAnalysisResult aiResult;
                if (spamResult.Severity == SpamSeverity.Harmful)
                {
                    aiResult = AiAnalysisResult.Unknown;
                }
                else
                {
                    aiResult = await aiAnalyzer.AnalyzeAsync(evt.Message, ct);
                }

                // ── Step 3: Decision ───────────────────────────────────────
                var decision = await decisionEngine.DecideAsync(
                    evt, spamResult, aiResult, ct);

                // Cập nhật state với kết quả phân tích
                state.IsSpam = decision.IsSpam;
                state.SpamSeverity = decision.SpamSeverity;
                state.Intent = decision.Intent;
                state.Sentiment = decision.Sentiment;
                state.ActionTaken = decision.Action;
                state.DecisionReason = decision.Reason;

                // ── Step 4: Execute Action ─────────────────────────────────
                await actionExecutor.ExecuteAsync(evt, decision.Action, ct);

                // ── Hoàn thành ─────────────────────────────────────────────
                state.Status = ProcessingStatus.Processed;
                state.ProcessedAt = DateTimeOffset.UtcNow;
                state.UpdatedAt = DateTimeOffset.UtcNow;
                await db.SaveChangesAsync(ct);

                _logger.LogInformation(
                    "[W{WorkerId}] Processed EventId={EventId} Action={Action}",
                    workerId, evt.EventId, decision.Action);

                // ── Commit offset Kafka ────────────────────────────────────
                CommitOffset(kafkaResult);
            }
            catch (OperationCanceledException) when (ct.IsCancellationRequested)
            {
                // Shutdown graceful — không commit, event sẽ được reprocess
                _logger.LogWarning(
                    "Processing cancelled for EventId={EventId} — will reprocess.",
                    evt.EventId);

                state.Status = ProcessingStatus.Received; // reset về Received
                state.UpdatedAt = DateTimeOffset.UtcNow;
                await db.SaveChangesAsync(CancellationToken.None); // dùng None vì CT đã cancel
            }
            catch (Exception ex)
            {
                _logger.LogError(ex,
                    "[W{WorkerId}] Failed EventId={EventId}. Attempt={Attempt}",
                    workerId, evt.EventId, state.RetryCount + 1);

                state.Status = ProcessingStatus.Failed;
                state.ErrorMessage = ex.Message;
                state.RetryCount++;
                state.UpdatedAt = DateTimeOffset.UtcNow;

                try
                {
                    await db.SaveChangesAsync(CancellationToken.None);
                }
                catch (Exception dbEx)
                {
                    _logger.LogError(dbEx,
                        "Failed to save error state for EventId={EventId}.", evt.EventId);
                }

                // Publish sang topic send_failed để Retry Service xử lý
                try
                {
                    await failedPublisher.PublishAsync(evt, ex.Message, CancellationToken.None);
                }
                catch (Exception pubEx)
                {
                    _logger.LogError(pubEx,
                        "Also failed to publish to send_failed. EventId={EventId}.", evt.EventId);
                }

                // Vẫn commit offset để không block partition
                // Event đã được publish sang send_failed để retry riêng
                CommitOffset(kafkaResult);
            }
        }

        // ── Commit helper ─────────────────────────────────────────────────────
        // Dùng offset store thay vì commit trực tiếp để không cần giữ consumer reference

        private void CommitOffset(ConsumeResult<string, string> result)
        {
            _processedOffsets.AddOrUpdate(
                result.TopicPartition,
                result.Offset,
                (_, existing) => result.Offset > existing ? result.Offset : existing);
        }

        // ── Config helpers ────────────────────────────────────────────────────

        private ConsumerConfig BuildConsumerConfig() => new()
        {
            BootstrapServers = _kafkaOpts.BootstrapServers,
            GroupId = _kafkaOpts.GroupId,
            EnableAutoCommit = false,
            AutoOffsetReset = AutoOffsetReset.Earliest,

            // Đủ thời gian cho AI call (10s timeout × MaxRetries = ~30s) + buffer
            MaxPollIntervalMs = 120_000,    // 2 phút

            // Session timeout phải < MaxPollIntervalMs
            SessionTimeoutMs = 30_000,     // 30 giây

            // Tối ưu throughput khi có burst
            FetchMinBytes = 1,
            FetchWaitMaxMs = 100,
        };

        private bool IsConfigValid() =>
            !string.IsNullOrWhiteSpace(_kafkaOpts.BootstrapServers) &&
            !string.IsNullOrWhiteSpace(_kafkaOpts.Topic) &&
            !string.IsNullOrWhiteSpace(_kafkaOpts.GroupId);
    }

    internal record ChannelItem(
        ConsumeResult<string, string> ConsumeResult,
        NormalizedFacebookEvent Event);
}
