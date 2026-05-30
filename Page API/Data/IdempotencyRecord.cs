using System;
using System.ComponentModel.DataAnnotations;

namespace Page_API.Data
{
    public class IdempotencyRecord
    {
        [Key]
        public string EventId { get; set; } = null!;
        
        public string Status { get; set; } = "PENDING"; // PENDING, SUCCESS, FAILED
        
        public DateTimeOffset CreatedAt { get; set; } = DateTimeOffset.UtcNow;
    }
}
