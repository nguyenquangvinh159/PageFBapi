using Microsoft.EntityFrameworkCore;

namespace BackendApi.Data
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
