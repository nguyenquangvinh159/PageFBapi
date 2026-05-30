using Microsoft.EntityFrameworkCore;

namespace Page_API.Data
{
    public class BackendDbContext : DbContext
    {
        public BackendDbContext(DbContextOptions<BackendDbContext> options)
            : base(options)
        {
        }

        public DbSet<IdempotencyRecord> IdempotencyRecords { get; set; } = null!;
    }
}
