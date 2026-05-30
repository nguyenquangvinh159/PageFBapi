using CoreService.Models;
using System.Text.Json;
using System.Text.RegularExpressions;

namespace CoreService.Services
{
    public class AiAnalyzer
    {
        // Timeout mỗi lần gọi API
        private const int RequestTimeoutSeconds = 10;

        // Số lần retry tối đa
        private const int MaxRetries = 2;

        // Delay giữa các lần retry (exponential backoff)
        private static readonly TimeSpan[] RetryDelays =
        [
            TimeSpan.FromSeconds(1),
            TimeSpan.FromSeconds(3)
        ];

        // Regex strip markdown fences ```json ... ```
        private static readonly Regex FenceRegex = new(
            @"^```(?:json)?\s*|\s*```$",
            RegexOptions.Multiline | RegexOptions.Compiled);

        private readonly HttpClient _httpClient;
        private readonly ILogger<AiAnalyzer> _logger;

        private static readonly JsonSerializerOptions JsonOpts = new()
        {
            PropertyNameCaseInsensitive = true
        };

        public AiAnalyzer(
            IHttpClientFactory factory,
            ILogger<AiAnalyzer> logger)
        {
            _httpClient = factory.CreateClient("claude");
            _logger = logger;
        }

        /// <summary>
        /// Phân tích intent + sentiment của comment.
        /// Tự động retry nếu API lỗi tạm thời.
        /// Trả về Unknown nếu tất cả retry đều thất bại.
        /// </summary>
        public async Task<AiAnalysisResult> AnalyzeAsync(
            string? message,
            CancellationToken outerCt = default)
        {
            if (string.IsNullOrWhiteSpace(message))
            {
                _logger.LogDebug("AI analysis skipped — empty message.");
                return AiAnalysisResult.Unknown;
            }

            // Truncate để tránh token quá lớn (max ~500 ký tự là đủ)
            var truncated = message.Length > 500 ? message[..500] : message;

            for (int attempt = 0; attempt <= MaxRetries; attempt++)
            {
                // Mỗi lần gọi có timeout riêng, không bị ảnh hưởng bởi outer CT
                using var timeoutCts = new CancellationTokenSource(
                    TimeSpan.FromSeconds(RequestTimeoutSeconds));
                using var linkedCts = CancellationTokenSource.CreateLinkedTokenSource(
                    outerCt, timeoutCts.Token);

                try
                {
                    var result = await CallClaudeAsync(truncated, linkedCts.Token);

                    if (attempt > 0)
                    {
                        _logger.LogInformation(
                            "AI analysis succeeded on attempt {Attempt}.", attempt + 1);
                    }

                    return result;
                }
                catch (OperationCanceledException) when (timeoutCts.IsCancellationRequested)
                {
                    _logger.LogWarning(
                        "AI analysis timed out (attempt {Attempt}/{Max}).",
                        attempt + 1, MaxRetries + 1);
                }
                catch (HttpRequestException ex)
                {
                    _logger.LogWarning(ex,
                        "AI analysis HTTP error (attempt {Attempt}/{Max}).",
                        attempt + 1, MaxRetries + 1);
                }
                catch (AiParseException ex)
                {
                    // Parse lỗi → retry không giúp ích, dùng fallback ngay
                    _logger.LogWarning(ex,
                        "AI response parse failed — using fallback.");
                    return AiAnalysisResult.Unknown;
                }
                catch (Exception ex)
                {
                    _logger.LogError(ex,
                        "Unexpected AI error (attempt {Attempt}/{Max}).",
                        attempt + 1, MaxRetries + 1);
                }

                // Chờ trước khi retry (không chờ ở lần cuối)
                if (attempt < MaxRetries)
                {
                    try
                    {
                        await Task.Delay(RetryDelays[attempt], outerCt);
                    }
                    catch (OperationCanceledException)
                    {
                        // outer CT bị cancel → dừng hẳn
                        break;
                    }
                }
            }

            _logger.LogWarning(
                "AI analysis failed after {Max} attempts — using Unknown fallback.",
                MaxRetries + 1);

            return AiAnalysisResult.Unknown;
        }

        // ── Gọi Claude API thực sự ───────────────────────────────────────────

        private async Task<AiAnalysisResult> CallClaudeAsync(
            string message, CancellationToken ct)
        {
            var requestBody = new
            {
                model = "claude-sonnet-4-6",
                max_tokens = 200,
                system = "You are a comment classification assistant. " +
                             "Respond ONLY with valid JSON. No explanation. No markdown.",
                messages = new[]
                {
                    new
                    {
                        role    = "user",
                        content = BuildPrompt(message)
                    }
                }
            };

            using var response = await _httpClient.PostAsJsonAsync(
                "https://api.anthropic.com/v1/messages", requestBody, ct);

            // 429 Rate limit hoặc 5xx → throw để retry
            if ((int)response.StatusCode == 429 || (int)response.StatusCode >= 500)
            {
                throw new HttpRequestException(
                    $"Claude API returned {(int)response.StatusCode}");
            }

            if (!response.IsSuccessStatusCode)
            {
                var errorBody = await response.Content.ReadAsStringAsync(ct);
                throw new HttpRequestException(
                    $"Claude API {(int)response.StatusCode}: {errorBody}");
            }

            // 4xx khác → không retry
            response.EnsureSuccessStatusCode();

            var responseBody = await response.Content.ReadAsStringAsync(ct);
            return ParseResponse(responseBody);
        }

        // ── Build prompt ngắn gọn ────────────────────────────────────────────

        private static string BuildPrompt(string message) => $$"""
            Analyze this Facebook comment:
            "{message}"
 
            Respond with ONLY this JSON (no other text):
            {
              "intent": "inquiry|complaint|praise|spam|neutral|other",
              "sentiment": "positive|neutral|negative",
              "confidence": <number 0.0 to 1.0>
            }
            """;

        // ── Parse JSON response từ Claude ────────────────────────────────────

        private AiAnalysisResult ParseResponse(string body)
        {
            try
            {
                using var doc = JsonDocument.Parse(body);

                // Lấy text từ content[0].text
                var textNode = doc.RootElement
                    .GetProperty("content")[0]
                    .GetProperty("text");

                var rawText = textNode.GetString() ?? string.Empty;

                // Strip markdown fences nếu model trả về ```json ... ```
                var cleaned = FenceRegex.Replace(rawText, string.Empty).Trim();

                var result = JsonSerializer.Deserialize<AiAnalysisResult>(cleaned, JsonOpts);

                if (result is null)
                    throw new AiParseException("Deserialized to null.");

                // Validate giá trị hợp lệ
                result.Intent = NormalizeIntent(result.Intent);
                result.Sentiment = NormalizeSentiment(result.Sentiment);
                result.Confidence = Math.Clamp(result.Confidence, 0.0, 1.0);

                return result;
            }
            catch (JsonException ex)
            {
                throw new AiParseException($"JSON parse error: {ex.Message}", ex);
            }
            catch (KeyNotFoundException ex)
            {
                throw new AiParseException($"Missing field in Claude response: {ex.Message}", ex);
            }
        }

        // ── Normalizers để tránh model trả về giá trị không mong muốn ────────

        private static readonly HashSet<string> ValidIntents =
            ["inquiry", "complaint", "praise", "spam", "neutral", "other"];

        private static readonly HashSet<string> ValidSentiments =
            ["positive", "neutral", "negative"];

        private static string NormalizeIntent(string? raw)
            => ValidIntents.Contains(raw?.ToLowerInvariant() ?? "")
                ? raw!.ToLowerInvariant()
                : "other";

        private static string NormalizeSentiment(string? raw)
            => ValidSentiments.Contains(raw?.ToLowerInvariant() ?? "")
                ? raw!.ToLowerInvariant()
                : "neutral";
    }
}
