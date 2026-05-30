using Confluent.Kafka;
using Microsoft.Extensions.Options;
using Page_API.Models;
using System.Text.Json;

namespace CoreService.Services
{
    public interface IFailedEventPublisher
    {
        Task PublishAsync(NormalizedFacebookEvent evt,
            string reason, CancellationToken ct);
    }

    public class FailedEventPublisher : IFailedEventPublisher, IDisposable
    {
        private readonly IProducer<string, string> _producer;
        private readonly ILogger<FailedEventPublisher> _logger;

        public FailedEventPublisher(
            IOptions<KafkaConsumerOptions> opts,
            ILogger<FailedEventPublisher> logger)
        {
            _logger = logger;

            var config = new ProducerConfig
            {
                BootstrapServers = opts.Value.BootstrapServers,
                EnableIdempotence = true,
                Acks = Acks.All
            };

            _producer = new ProducerBuilder<string, string>(config).Build();
        }

        public async Task PublishAsync(
            NormalizedFacebookEvent evt,
            string reason,
            CancellationToken ct)
        {
            // Serialize an toàn — bỏ RawEvent ra ngoài
            var payload = JsonSerializer.Serialize(new
            {
                EventId      = evt.EventId,
                Source       = evt.Source,
                EventType    = evt.EventType,
                PageId       = evt.PageId,
                PostId       = evt.PostId,
                CommentId    = evt.CommentId,
                ActorId      = evt.ActorId,
                Message      = evt.Message,
                CreatedAt    = evt.CreatedAt,
                ReceivedAt   = evt.ReceivedAt,
                SchemaVersion = evt.SchemaVersion,
                FailReason   = reason,
                FailedAt     = DateTimeOffset.UtcNow
            });

            await _producer.ProduceAsync("send_failed",
                new Message<string, string>
                {
                    Key   = evt.EventId,
                    Value = payload
                }, ct);

            _logger.LogWarning(
                "Event published to send_failed. EventId={EventId} Reason={Reason}",
                evt.EventId, reason);
        }
        public void Dispose()
        {
            _producer.Flush(TimeSpan.FromSeconds(5));
            _producer.Dispose();
        }
    }
}
