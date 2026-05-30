using Page_API.Models;

namespace Page_API.Services
{
    public class FacebookEventHandler : IFacebookEventHandler
    {
        private readonly ILogger<FacebookEventHandler> _logger;
        private readonly IFacebookService _facebookService;

        public FacebookEventHandler(ILogger<FacebookEventHandler> logger, IFacebookService facebookService)
        {
            _logger = logger;
            _facebookService = facebookService;
        }

        public async Task HandleAsync(NormalizedFacebookEvent normalizedEvent, CancellationToken cancellationToken)
        {
            _logger.LogInformation(
                "Đang tiến hành gửi lệnh trả lời cho EventId={EventId} PageId={PageId} CommentId={CommentId}",
                normalizedEvent.EventId,
                normalizedEvent.PageId,
                normalizedEvent.CommentId);

            // Giả định: nếu có CommentId thì là reply vào comment, nếu chỉ có PageId thì là tạo post mới
            if (!string.IsNullOrEmpty(normalizedEvent.CommentId))
            {
                var message = normalizedEvent.Message ?? "Xin chào! (Tự động trả lời)";
                await _facebookService.ReplyToCommentAsync(normalizedEvent.CommentId, message);
                _logger.LogInformation("=> Đã trả lời thành công bình luận {CommentId}", normalizedEvent.CommentId);
            }
            else if (!string.IsNullOrEmpty(normalizedEvent.PageId))
            {
                var request = new CreatePostRequest { Message = normalizedEvent.Message ?? "Post tự động" };
                await _facebookService.CreatePostAsync(normalizedEvent.PageId, request);
                _logger.LogInformation("=> Đã đăng bài thành công lên page {PageId}", normalizedEvent.PageId);
            }
            else
            {
                _logger.LogWarning("Không có CommentId hay PageId để xử lý lệnh này.");
            }
        }
    }
}
