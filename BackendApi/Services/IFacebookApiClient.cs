namespace BackendApi.Services
{
    public interface IFacebookApiClient
    {
        /// <summary>Ẩn một comment (is_hidden = true).</summary>
        Task<bool> HideCommentAsync(string commentId, CancellationToken ct = default);

        /// <summary>Hiện lại comment đã ẩn.</summary>
        Task<bool> UnhideCommentAsync(string commentId, CancellationToken ct = default);

        /// <summary>Xóa hẳn một comment.</summary>
        Task<bool> DeleteCommentAsync(string commentId, CancellationToken ct = default);

        /// <summary>Block user khỏi Page (yêu cầu quyền MODERATE).</summary>
        Task<bool> BlockUserAsync(string pageId, string userId, CancellationToken ct = default);

        /// <summary>Unblock user.</summary>
        Task<bool> UnblockUserAsync(string pageId, string userId, CancellationToken ct = default);

        /// <summary>Trả lời một comment.</summary>
        Task<bool> ReplyToCommentAsync(string commentId, string message, CancellationToken ct = default);

        // Proxy Methods
        Task<string> GetPostsAsync(string pageId, CancellationToken ct = default);
        Task<string> CreatePostAsync(string pageId, string message, CancellationToken ct = default);
        Task<string> GetCommentsAsync(string postId, CancellationToken ct = default);
    }
}
