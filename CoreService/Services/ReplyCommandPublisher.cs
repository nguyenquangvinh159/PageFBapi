using Confluent.Kafka;
using Microsoft.Extensions.Options;
using Page_API.Models;
using System.Text.Json;

namespace CoreService.Services
{
    public interface IReplyCommandPublisher
    {
        Task PublishAsync(string eventId, string action, string message, string pageId, string? commentId, CancellationToken ct);
    }

    public class ReplyCommandPublisher : IReplyCommandPublisher, IDisposable
    {
        private readonly IProducer<string, string> _producer;
        private readonly ILogger<ReplyCommandPublisher> _logger;

        public ReplyCommandPublisher(
            IOptions<KafkaConsumerOptions> opts,
            ILogger<ReplyCommandPublisher> logger)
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
            string eventId,
            string action,
            string message,
            string pageId,
            string? commentId,
            CancellationToken ct)
        {
            var payload = JsonSerializer.Serialize(new
            {
                EventId = eventId,
                Action = action,
                Message = message,
                PageId = pageId,
                CommentId = commentId
            });

            await _producer.ProduceAsync("reply_commands",
                new Message<string, string>
                {
                    Key = eventId,
                    Value = payload
                }, ct);

            _logger.LogInformation(
                "Đã tự động đẩy lệnh '{Action}' vào topic 'reply_commands' cho EventId={EventId}",
                action, eventId);
        }

        public void Dispose()
        {
            _producer.Flush(TimeSpan.FromSeconds(5));
            _producer.Dispose();
        }
    }
}
