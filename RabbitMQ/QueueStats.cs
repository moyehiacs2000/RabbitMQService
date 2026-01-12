using System;
using System.Collections.Generic;
using System.Linq;
using System.Text;
using System.Threading.Tasks;

namespace RabbitMQ
{
    public class QueueStats
    {
        public QueueType QueueType { get; set; }
        public uint HotQueueMessageCount { get; set; }
        public uint ColdQueueMessageCount { get; set; }
        public uint HotQueueConsumerCount { get; set; }
        public uint ColdQueueConsumerCount { get; set; }
    }
}
