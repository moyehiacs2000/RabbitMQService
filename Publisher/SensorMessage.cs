using System;
using System.Collections.Generic;
using System.Linq;
using System.Text;
using System.Threading.Tasks;

namespace Publisher
{
    public class SensorMessage
    {
        public string SensorId { get; set; }
        public double Temperature { get; set; }
        public double Pressure { get; set; }
        public DateTime ReadingTime { get; set; }
        public int DataSize { get; set; } // Size in bytes
    }
}
