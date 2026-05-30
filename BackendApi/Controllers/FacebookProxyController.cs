using BackendApi.Services;
using Microsoft.AspNetCore.Mvc;

namespace BackendApi.Controllers
{
    [ApiController]
    [Route("api/[controller]")]
    public class FacebookProxyController : ControllerBase
    {
        private readonly IFacebookApiClient _fbClient;

        public FacebookProxyController(IFacebookApiClient fbClient)
        {
            _fbClient = fbClient;
        }

        [HttpGet("posts/{pageId}")]
        public async Task<IActionResult> GetPosts(string pageId, CancellationToken ct)
        {
            try
            {
                var result = await _fbClient.GetPostsAsync(pageId, ct);
                return Content(result, "application/json");
            }
            catch (Exception ex)
            {
                return StatusCode(500, new { error = ex.Message });
            }
        }

        [HttpPost("post/{pageId}")]
        public async Task<IActionResult> CreatePost(string pageId, [FromBody] CreatePostRequest request, CancellationToken ct)
        {
            try
            {
                if (string.IsNullOrEmpty(request.Message))
                {
                    return BadRequest(new { error = "Message cannot be empty." });
                }
                var result = await _fbClient.CreatePostAsync(pageId, request.Message, ct);
                return Content(result, "application/json");
            }
            catch (Exception ex)
            {
                return StatusCode(500, new { error = ex.Message });
            }
        }

        [HttpGet("comments/{postId}")]
        public async Task<IActionResult> GetComments(string postId, CancellationToken ct)
        {
            try
            {
                var result = await _fbClient.GetCommentsAsync(postId, ct);
                return Content(result, "application/json");
            }
            catch (Exception ex)
            {
                return StatusCode(500, new { error = ex.Message });
            }
        }
    }

    public class CreatePostRequest
    {
        public string Message { get; set; } = string.Empty;
    }
}
