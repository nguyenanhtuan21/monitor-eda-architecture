# Kafka Telemetry Integration

Hướng dẫn tích hợp và sử dụng OpenTelemetry với Prometheus và Tempo cho Kafka Producer/Consumer.

## 🏗️ Kiến trúc Telemetry

```
┌─────────────────┐    ┌──────────────────┐    ┌─────────────────┐
│  Kafka Producer │    │  Kafka Consumer  │    │   Kafka Broker  │
│                 │    │                  │    │                 │
│ ┌─────────────┐ │    │ ┌──────────────┐ │    │ ┌─────────────┐ │
│ │OpenTelemetry│ │    │ │OpenTelemetry │ │    │ │JMX Exporter │ │
│ │   + Traces  │ │    │ │   + Traces   │ │    │ │   + Metrics  │ │
│ └─────────────┘ │    │ └──────────────┘ │    │ └─────────────┘ │
│ ┌─────────────┐ │    │ ┌──────────────┐ │    │ ┌─────────────┐ │
│ │ Prometheus  │ │    │ │ Prometheus   │ │    │ │ Prometheus  │ │
│ │   Metrics   │ │    │ │   Metrics    │ │    │ │   Metrics   │ │
│ └─────────────┘ │    │ └──────────────┘ │    │ └─────────────┘ │
└─────────────────┘    └──────────────────┘    └─────────────────┘
         │                       │                       │
         └───────────────────────┼───────────────────────┘
                                 │
                    ┌─────────────────┐
                    │   Prometheus    │
                    │   + Grafana    │
                    └─────────────────┘
                                 │
                    ┌─────────────────┐
                    │      Tempo      │
                    │   (Traces)      │
                    └─────────────────┘
```

## 🚀 Bắt đầu nhanh

### 1. Khởi động stack monitoring
```bash
# Khởi động tất cả services
docker-compose up -d

# Kiểm tra status
docker-compose ps
```

### 2. Cài đặt dependencies
```bash
# Producer
cd code-demo/producer
npm install

# Consumer
cd ../consumer
npm install
```

### 3. Chạy với telemetry
```bash
# Terminal 1: Producer với telemetry
cd code-demo/producer
npm run telemetry

# Terminal 2: Consumer với telemetry
cd code-demo/consumer
npm run telemetry
```

## 📊 Metrics Endpoint

### Producer Metrics
- **URL**: `http://localhost:3001/metrics`
- **Port**: 3001 (có thể cấu hình qua `PRODUCER_METRICS_PORT`)

### Consumer Metrics
- **URL**: `http://localhost:3002/metrics`
- **Port**: 3002 (có thể cấu hình qua `CONSUMER_METRICS_PORT`)

### Kafka JMX Metrics
- **URL**: `http://localhost:9308/metrics`
- **Port**: 9308

## 🔧 Cấu hình Environment Variables

### OpenTelemetry Configuration
```bash
# Service identification
SERVICE_NAME=kafka-producer  # hoặc kafka-consumer
SERVICE_VERSION=1.0.0
ENVIRONMENT=development

# Tempo (Traces)
TEMPO_ENDPOINT=http://localhost:4317

# Prometheus Metrics
ENABLE_METRICS=true
PRODUCER_METRICS_PORT=3001
CONSUMER_METRICS_PORT=3002

# Sampling
SAMPLING_TYPE=traceidratio
SAMPLING_RATIO=1.0
```

## 📈 Available Metrics

### Producer Metrics
```prometheus
# Total messages sent
kafka_producer_messages_total{topic, message_type, status}

# Send duration histogram
kafka_producer_send_duration_seconds{topic, message_type}

# Connection status
kafka_producer_connection_status

# OpenTelemetry metrics
kafka_producer_messages{topic, message_type, status}
kafka_producer_duration{topic, message_type}
```

### Consumer Metrics
```prometheus
# Total messages consumed
kafka_consumer_messages_total{topic, message_type, status}

# Processing duration
kafka_consumer_processing_duration_seconds{topic, message_type}

# Consumer lag
kafka_consumer_lag{topic, partition}

# Connection status
kafka_consumer_connection_status

# OpenTelemetry metrics
kafka_consumer_messages{topic, message_type, status}
kafka_consumer_duration{topic, message_type}
```

### Kafka Broker Metrics (JMX)
```prometheus
# Server metrics
kafka_server_brokertopicmetrics_messagesin_total
kafka_server_brokertopicmetrics_bytesout_total
kafka_server_brokertopicmetrics_bytesin_total

# Log metrics
kafka_log_log_size
kafka_log_log_start_offset
kafka_log_log_end_offset
```

## 🔍 Traces

### OpenTelemetry Spans
- **Producer Spans**:
  - `kafka.producer.send.{message_type}`
  - `producer.runProducer`
  - `producer.sendSingleMessage`
  - `producer.startStreaming`

- **Consumer Spans**:
  - `consumer.processMessage`
  - `consumer.process.{message_type}`

### Trace Attributes
- `messaging.system`: kafka
- `messaging.destination`: topic name
- `messaging.message_id`: message key
- `messaging.kafka.partition`: partition number
- `messaging.kafka.offset`: message offset
- `messaging.kafka.message_type`: custom message type

## 🎯 Grafana Dashboards

### Access Grafana
- **URL**: `http://localhost:3000`
- **Username**: admin
- **Password**: admin

### Available Dashboards
1. **Kafka Overview**: Tổng quan hệ thống Kafka
2. **Producer Metrics**: Metrics chi tiết cho producer
3. **Consumer Metrics**: Metrics chi tiết cho consumer
4. **Kafka Broker**: Metrics từ JMX exporter

## 🧪 Testing Telemetry

### 1. Test Producer
```bash
# Gửi single message
cd code-demo/producer
npm run telemetry single "Test message with telemetry"

# Start streaming
npm run telemetry stream 1000  # mỗi 1 giây
```

### 2. Test Consumer
```bash
# Lắng nghe với telemetry
cd code-demo/consumer
npm run telemetry
```

### 3. Verify Metrics
```bash
# Kiểm tra producer metrics
curl http://localhost:3001/metrics

# Kiểm tra consumer metrics
curl http://localhost:3002/metrics

# Kiểm tra Kafka metrics
curl http://localhost:9308/metrics
```

### 4. Verify Traces
```bash
# Kiểm tra Tempo UI
open http://localhost:3200

# Hoặc curl trace data
curl -X GET http://localhost:3200/api/search?q=service.name=kafka-producer
```

## 🔍 Troubleshooting

### Common Issues

1. **Metrics không hiện ra**
   ```bash
   # Kiểm tra port
   netstat -tlnp | grep :3001
   netstat -tlnp | grep :3002
   
   # Kiểm tra environment variables
   env | grep ENABLE_METRICS
   ```

2. **Traces không xuất hiện**
   ```bash
   # Kiểm tra Tempo connection
   curl http://localhost:4317
   
   # Kiểm trace exporter logs
   docker-compose logs tempo
   ```

3. **Kafka connection errors**
   ```bash
   # Kiểm tra Kafka container
   docker-compose logs kafka
   
   # Kiểm tra topic
   docker exec kafka kafka-topics --bootstrap-server localhost:9092 --list
   ```

### Debug Mode
```bash
# Enable debug logging
OTEL_LOG_LEVEL=debug npm run telemetry

# Check telemetry configuration
node -e "console.log(require('./telemetry-config.js'))"
```

## 📚 Advanced Configuration

### Custom Sampling
```javascript
// Trong telemetry-config.js
sampling: {
  type: 'parentbased_traceidratio',
  ratio: 0.1, // 10% sampling
}
```

### Custom Metrics
```javascript
// Thêm custom metrics
const customCounter = meter.createCounter('custom_operations', {
  description: 'Custom operation counter'
});

customCounter.add(1, { operation: 'custom_op', status: 'success' });
```

### Custom Attributes
```javascript
// Thêm custom attributes vào spans
span.setAttributes({
  'custom.attribute': 'value',
  'user.id': userId,
});
```

## 🔗 Useful Links

- [OpenTelemetry Documentation](https://opentelemetry.io/docs/)
- [Prometheus Documentation](https://prometheus.io/docs/)
- [Grafana Documentation](https://grafana.com/docs/)
- [Tempo Documentation](https://grafana.com/docs/tempo/)
- [Kafka Documentation](https://kafka.apache.org/documentation/)
