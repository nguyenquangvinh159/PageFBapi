using System.Text.Json.Serialization;

namespace CoreService.Models
{
    public class AiAnalysisResult
    {
        [JsonPropertyName("intent")]
        public string Intent { get; set; } = "other";

        [JsonPropertyName("sentiment")]
        public string Sentiment { get; set; } = "neutral";

        [JsonPropertyName("confidence")]
        public double Confidence { get; set; } = 0.0;

        /// <summary>Fallback khi AI không khả dụng.</summary>
        public static AiAnalysisResult Unknown => new()
        {
            Intent = "other",
            Sentiment = "neutral",
            Confidence = 0.0
        };

        /// <summary>Độ tin cậy đủ cao để dùng kết quả AI.</summary>
        public bool IsReliable => Confidence >= 0.6;
    }

    // ─────────────────────────────────────────────────────────────────────────
    // Custom exception để phân biệt lỗi parse vs lỗi mạng
    // ─────────────────────────────────────────────────────────────────────────
    public class AiParseException : Exception
    {
        public AiParseException(string message) : base(message) { }
        public AiParseException(string message, Exception inner) : base(message, inner) { }
    }
}
