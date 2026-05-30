using CoreService.Data;
using CoreService.Models;
using Page_API.Models;

namespace CoreService.Services
{
    public class ActionExecutor
    {
        private readonly CoreDbContext _db;
        private readonly ILogger<ActionExecutor> _logger;
        private readonly IReplyCommandPublisher _replyPublisher;

        public ActionExecutor(CoreDbContext db,
            ILogger<ActionExecutor> logger, IReplyCommandPublisher replyPublisher)
        {
            _db = db; _logger = logger; _replyPublisher = replyPublisher;
        }

        public async Task ExecuteAsync(
            NormalizedFacebookEvent evt,
            DecisionAction action,
            CancellationToken ct)
        {
            switch (action)
            { 
                case DecisionAction.HideComment:
                    await _replyPublisher.PublishAsync(
                        eventId: evt.EventId,
                        action: "hide_comment",
                        message: "",
                        pageId: evt.PageId ?? "",
                        commentId: evt.CommentId,
                        ct: ct);
                    _logger.LogInformation("Pushed HideComment for comment {CommentId}", evt.CommentId);
                    break;

                case DecisionAction.BlacklistUser:
                    await AddToBlacklistAsync(evt, ct);
                    await _replyPublisher.PublishAsync(
                        eventId: evt.EventId,
                        action: "hide_comment",
                        message: "",
                        pageId: evt.PageId ?? "",
                        commentId: evt.CommentId,
                        ct: ct);
                    await _replyPublisher.PublishAsync(
                        eventId: evt.EventId + "_block", // Generate unique ID for block command
                        action: "block_user",
                        message: evt.ActorId ?? "", // Using message to pass ActorId
                        pageId: evt.PageId ?? "",
                        commentId: evt.CommentId,
                        ct: ct);
                    _logger.LogWarning("Blacklisted user {ActorId} and pushed commands", evt.ActorId);
                    break;

                case DecisionAction.QueueForReview:
                    await _replyPublisher.PublishAsync(
                        eventId: evt.EventId,
                        action: "hide_comment",
                        message: "",
                        pageId: evt.PageId ?? "",
                        commentId: evt.CommentId,
                        ct: ct);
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
                        action: "auto_reply",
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
