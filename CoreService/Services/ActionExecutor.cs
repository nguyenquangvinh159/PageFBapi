using CoreService.Data;
using CoreService.Models;
using Page_API.Models;

namespace CoreService.Services
{
    public class ActionExecutor
    {
        private readonly IFacebookApiClient _fb;
        private readonly CoreDbContext _db;
        private readonly ILogger<ActionExecutor> _logger;
        private readonly IReplyCommandPublisher _replyPublisher;

        public ActionExecutor(IFacebookApiClient fb, CoreDbContext db,
            ILogger<ActionExecutor> logger, IReplyCommandPublisher replyPublisher)
        {
            _fb = fb; _db = db; _logger = logger; _replyPublisher = replyPublisher;
        }

        public async Task ExecuteAsync(
            NormalizedFacebookEvent evt,
            DecisionAction action,
            CancellationToken ct)
        {
            switch (action)
            { 
                case DecisionAction.HideComment:
                    await _fb.HideCommentAsync(evt.CommentId!, ct);
                    _logger.LogInformation("Hidden comment {CommentId}", evt.CommentId);
                    break;

                case DecisionAction.BlacklistUser:
                    await AddToBlacklistAsync(evt, ct);
                    await _fb.HideCommentAsync(evt.CommentId!, ct);
                    _logger.LogWarning("Blacklisted user {ActorId}", evt.ActorId);
                    break;

                case DecisionAction.QueueForReview:
                    await _fb.HideCommentAsync(evt.CommentId!, ct);
                    _db.ReviewQueueItems.Add(new ReviewQueueItem
                    {
                        EventId = evt.EventId,
                        CommentId = evt.CommentId ?? "",
                        Reason = "harmful_or_scam",
                        QueuedAt = DateTimeOffset.UtcNow
                    });
                    await _db.SaveChangesAsync(ct);
                    break;

                case DecisionAction.AutoReply:
                    // Tự động sinh nội dung trả lời (ở đây dùng nội dung mặc định đơn giản)
                    var replyMessage = "Cảm ơn bạn đã để lại bình luận! Chúc bạn một ngày tốt lành. (Auto-reply từ AI)";
                    
                    // Gửi lệnh sang topic reply_commands để Page API nhận và gọi Facebook Graph API
                    await _replyPublisher.PublishAsync(
                        eventId: evt.EventId,
                        message: replyMessage,
                        pageId: evt.PageId ?? "",
                        commentId: evt.CommentId,
                        ct: ct);
                    
                    _logger.LogInformation("Pushed AutoReply for comment {CommentId} to Kafka", evt.CommentId);
                    break;
            }
        }

        private async Task AddToBlacklistAsync(
            NormalizedFacebookEvent evt, CancellationToken ct)
        {
            var user = await _db.BlacklistedUsers
                .FindAsync([evt.ActorId!, evt.PageId], ct);

            if (user is null)
            {
                _db.BlacklistedUsers.Add(new BlacklistedUser
                {
                    UserId = evt.ActorId!,
                    PageId = evt.PageId,
                    SpamCount = 1,
                    FirstSpamAt = DateTimeOffset.UtcNow,
                    LastSpamAt = DateTimeOffset.UtcNow
                });
            }
            else
            {
                user.SpamCount++;
                user.LastSpamAt = DateTimeOffset.UtcNow;
            }

            await _db.SaveChangesAsync(ct);
        }
    }
}
