using CoreService.Data;
using CoreService.Models;
using Microsoft.EntityFrameworkCore;
using Page_API.Models;

namespace CoreService.Services
{
    public class DecisionEngine
    {
        // Ngưỡng spam lặp lại trong 24h để blacklist
        private const int BlacklistThreshold = 3;

        // Ngưỡng vi phạm tích lũy để đề xuất block hẳn trên Facebook
        private const int BlockThreshold = 5;

        private readonly CoreDbContext _db;
        private readonly ILogger<DecisionEngine> _logger;

        public DecisionEngine(CoreDbContext db, ILogger<DecisionEngine> logger)
        {
            _db = db;
            _logger = logger;
        }

        /// <summary>
        /// Quyết định action dựa trên kết quả spam + AI.
        /// Ưu tiên: Harmful > Blacklisted user > Repeated spam > Light spam > None
        /// </summary>
        public async Task<DecisionResult> DecideAsync(
            NormalizedFacebookEvent evt,
            SpamResult spam,
            AiAnalysisResult ai,
            CancellationToken ct = default)
        {
            // ── 1. Không spam → Không ẩn, mà chuyển sang AutoReply ────────────────
            if (!spam.IsSpam)
            {
                // Nếu comment bình thường, hệ thống quyết định AutoReply
                return DecisionResult.Create(
                    DecisionAction.AutoReply, spam, ai,
                    "Not spam — triggering auto reply");
            }

            var actorId = evt.ActorId;
            var pageId = evt.PageId;

            // ── 2. Kiểm tra user đã trong blacklist chưa ────────────────────
            if (!string.IsNullOrWhiteSpace(actorId))
            {
                var blacklisted = await _db.BlacklistedUsers
                    .AsNoTracking()
                    .FirstOrDefaultAsync(
                        u => u.UserId == actorId && u.PageId == pageId, ct);

                if (blacklisted is not null)
                {
                    var totalViolations = await CountUserSpamAllTimeAsync(actorId, pageId, ct);

                    _logger.LogWarning(
                        "Blacklisted user detected. ActorId={ActorId} TotalViolations={Count}",
                        actorId, totalViolations);

                    // Vượt ngưỡng block → đề xuất block hẳn trên Facebook Page
                    if (totalViolations >= BlockThreshold)
                    {
                        return DecisionResult.Create(
                            DecisionAction.BlockUser, spam, ai,
                            $"User exceeded block threshold ({totalViolations} violations)");
                    }

                    // Vẫn trong blacklist nhưng chưa đến ngưỡng block
                    // → hide comment, không auto reply
                    return DecisionResult.Create(
                        DecisionAction.HideComment, spam, ai,
                        "User is blacklisted — hide without reply");
                }
            }

            // ── 3. Phân loại theo mức độ spam ────────────────────────────────
            switch (spam.Severity)
            {
                // Nội dung độc hại / scam / bot rõ ràng
                case SpamSeverity.Harmful:
                    _logger.LogWarning(
                        "Harmful content detected. CommentId={CommentId} Reason={Reason}",
                        evt.CommentId, spam.Reason);

                    return DecisionResult.Create(
                        DecisionAction.QueueForReview, spam, ai,
                        $"Harmful content: {spam.Reason}");

                // Spam nhẹ → kiểm tra tần suất trong 24h
                case SpamSeverity.Light:
                    if (string.IsNullOrWhiteSpace(actorId))
                    {
                        // Không có actorId → chỉ hide, không thể track user
                        return DecisionResult.Create(
                            DecisionAction.HideComment, spam, ai,
                            "Light spam — unknown actor");
                    }

                    var spamCount24h = await CountUserSpamLast24hAsync(actorId, pageId, ct);

                    _logger.LogInformation(
                        "Light spam. ActorId={ActorId} SpamCount24h={Count}",
                        actorId, spamCount24h + 1); // +1 vì event hiện tại chưa được lưu

                    // Lần này là lần thứ >= BlacklistThreshold → blacklist
                    // (+1 vì event hiện tại chưa được commit vào DB)
                    if (spamCount24h + 1 >= BlacklistThreshold)
                    {
                        return DecisionResult.Create(
                            DecisionAction.BlacklistUser, spam, ai,
                            $"Repeated spam {spamCount24h + 1} times in 24h → blacklist");
                    }

                    // Spam nhẹ, chưa đủ ngưỡng → hide bình luận
                    return DecisionResult.Create(
                        DecisionAction.HideComment, spam, ai,
                        $"Light spam — occurrence {spamCount24h + 1}/{BlacklistThreshold}");

                default:
                    return DecisionResult.Create(
                        DecisionAction.HideComment, spam, ai,
                        "Unknown spam severity — default hide");
            }
        }

        // ── Private helpers ──────────────────────────────────────────────────

        /// <summary>Đếm số event spam của user trong vòng 24 giờ qua.</summary>
        private Task<int> CountUserSpamLast24hAsync(
            string actorId, string pageId, CancellationToken ct)
        {
            var since = DateTimeOffset.UtcNow.AddHours(-24);

            return _db.EventStates
                .AsNoTracking()
                .CountAsync(e =>
                    e.ActorId == actorId &&
                    e.PageId == pageId &&
                    e.IsSpam == true &&
                    e.ReceivedAt >= since,
                    ct);
        }

        /// <summary>Đếm tổng số vi phạm của user từ trước tới nay.</summary>
        private Task<int> CountUserSpamAllTimeAsync(
            string actorId, string pageId, CancellationToken ct)
        {
            return _db.EventStates
                .AsNoTracking()
                .CountAsync(e =>
                    e.ActorId == actorId &&
                    e.PageId == pageId &&
                    e.IsSpam == true,
                    ct);
        }
    }
}
