using System;
using System.Collections.Generic;
using System.Linq;
using System.Text;
using System.Threading.Tasks;

namespace RabbitMQ
{
    public class DualQueueConfig
    {
        public string HostName { get; set; } = "localhost";
        public int Port { get; set; } = 5672;
        public string UserName { get; set; } = "guest";
        public string Password { get; set; } = "guest";
        public string VirtualHost { get; set; } = "/";

        // Hot queue TTL in milliseconds (real-time window)
        public int HotQueueTTL { get; set; } = 5000; // 5 seconds

        // Cold queue max size in bytes (~100 GB)
        public long ColdQueueMaxSizeBytes { get; set; } = 100L * 1024 * 1024 * 1024; // 100 GB

        // Prefetch count for consumers
        public ushort PrefetchCount { get; set; } = 1;
    }
}
