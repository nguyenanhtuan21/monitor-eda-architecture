# Kafka Demo với OpenTelemetry

Demo Kafka Producer và Consumer bằng Node.js với đầy đủ tích hợp OpenTelemetry cho monitoring và tracing.

## 📁 Cấu trúc thư mục

```
code/
├── shared/
│   └── telemetry.js          # OpenTelemetry configuration chung
├── producer/
│   ├── package.json           # Dependencies cho producer
│   └── producer.js            # Kafka Producer với telemetry
├── consumer/
│   ├── package.json           # Dependencies cho consumer
│   └── consumer.js            # Kafka Consumer với telemetry
└── README.md                  # File này
```

## 🚀 Quick Start

### 1. Cài đặt dependencies

```bash
# Producer dependencies
cd code/producer
npm install

# Consumer dependencies  
cd ../consumer
npm install
```

### 2. Khởi động Kafka stack

Đảm bảo Kafka đang chạy (sử dụng docker-compose từ thư mục gốc):

```bash
cd ../../
docker-compose up -d kafka
```

### 3. Chạy Producer

```bash
# Demo basic (gửi 3 messages)
npm start

# Gửi single message
npm run single "Hello from producer!"

# Streaming messages mỗi 2 giây
npm run stream

# Streaming với custom interval (1 giây)
npm run stream 1000

# Development mode với đầy đủ telemetry
npm run dev
```

### 4. Chạy Consumer

```bash
# Lắng nghe messages mới
npm start

# Đọc tất cả messages từ đầu
npm run from-beginning

# Batch processing mode
npm run batch

# Manual commit mode
npm run manual

# Xem thông tin consumer
npm run info

# Development mode với đầy đủ telemetry
npm run dev
```

## 📊 Monitoring & Metrics

### Producer Metrics
- **URL**: `http://localhost:3001/metrics`
- **Health Check**: `http://localhost:3001/health`

### Consumer Metrics
- **URL**: `http://localhost:3002/metrics`
- **Health Check**: `http://localhost:3002/health`

### Key Metrics

#### Producer
- `kafka_producer_messages_total` - Tổng số messages đã gửi
- `kafka_producer_send_duration_seconds` - Thời gian gửi message
- `kafka_producer_connection_status` - Trạng thái kết nối

#### Consumer
- `kafka_consumer_messages_total` - Tổng số messages đã nhận
- `kafka_consumer_processing_duration_seconds` - Thời gian xử lý message
- `kafka_consumer_connection_status` - Trạng thái kết nối

## 🔍 OpenTelemetry Tracing

### Configuration
- **Service Name**: `kafka-producer` / `kafka-consumer`
- **Environment**: `development` (mặc định)
- **Tempo Endpoint**: `http://localhost:4317`

### Spes có sẵn
- `kafka.producer.send.{message_type}` - Producer gửi message
- `consumer.processMessage` - Consumer xử lý message
- `consumer.process.{message_type}` - Xử lý theo loại message

### Environment Variables
```bash
# Service configuration
SERVICE_NAME=kafka-producer
SERVICE_VERSION=1.0.0
ENVIRONMENT=development

# Telemetry configuration
TEMPO_ENDPOINT=http://localhost:4317
ENABLE_METRICS=true
PRODUCER_METRICS_PORT=3001
CONSUMER_METRICS_PORT=3002
```

## 📝 Message Format

### Structure
```json
{
  "id": 1234567890,
  "message": "Nội dung message",
  "timestamp": "2025-12-12T07:55:00.000Z",
  "type": "welcome|info|status|user-input|stream"
}
```

### Message Types
- `welcome` - Message chào mừng
- `info` - Message thông tin
- `status` - Message trạng thái
- `user-input` - Message từ người dùng
- `stream` - Message streaming

## 🛠️ Development Commands

### Producer
```bash
npm start                    # Demo basic
npm run demo                 # Demo basic (alias)
npm run single <message>      # Gửi single message
npm run stream [interval]     # Streaming messages
npm run metrics              # Xem metrics
npm run telemetry            # Chạy với telemetry
npm run dev                  # Development mode
npm run install-deps         # Install dependencies
```

### Consumer
```bash
npm start                    # Lắng nghe messages mới
npm run listen               # Lắng nghe messages mới (alias)
npm run from-beginning       # Đọc từ đầu
npm run batch                # Batch processing
npm run manual               # Manual commit
npm run info                 # Xem thông tin
npm run metrics              # Xem metrics
npm run telemetry            # Chạy với telemetry
npm run dev                  # Development mode
npm run install-deps         # Install dependencies
```

## 🐛 Troubleshooting

### Common Issues

#### 1. Connection Error
```
❌ Lỗi khi gửi message: BrokerNotAvailableError: The broker is not available
```
**Solution**: Kiểm tra Kafka container đang chạy:
```bash
docker-compose ps kafka
docker-compose logs kafka
```

#### 2. Port Conflicts
```
Error: listen EADDRINUSE :::3001
```
**Solution**: Thay đổi port metrics:
```bash
PRODUCER_METRICS_PORT=3003 npm start
```

#### 3. Telemetry Not Working
**Solution**: Kiểm tra Tempo container:
```bash
docker-compose ps tempo
curl http://localhost:3200/api/search
```

### Debug Commands
```bash
# Check Kafka topics
docker exec kafka kafka-topics --bootstrap-server localhost:9092 --list

# Check consumer groups
docker exec kafka kafka-consumer-groups --bootstrap-server localhost:9092 --list

# Test metrics endpoint
curl http://localhost:3001/metrics
curl http://localhost:3002/metrics

# Check health endpoints
curl http://localhost:3001/health
curl http://localhost:3002/health
```

## 📚 Advanced Usage

### Custom Metrics
Thêm custom metrics trong code:

```javascript
const customCounter = new promClient.Counter({
  name: 'custom_operations_total',
  help: 'Total custom operations',
  labelNames: ['operation_type']
});

customCounter.inc({ operation_type: 'custom_op' });
```

### Custom Tracing
Tạo custom spans:

```javascript
const tracer = trace.getTracer('custom-service');
const span = tracer.startSpan('custom.operation', {
  attributes: {
    'custom.attribute': 'value'
  }
});

// Your code here
span.end();
```

## 🔗 Integration với Monitoring Stack

### Grafana Dashboard
1. Mở Grafana: `http://localhost:3000`
2. Add Prometheus data source: `http://host.docker.internal:9090`
3. Add Tempo data source: `http://host.docker.internal:3200`
4. Import dashboard hoặc tạo mới

### Prometheus Queries
```promql
# Producer rate
rate(kafka_producer_messages_total[5m])

# Consumer rate  
rate(kafka_consumer_messages_total[5m])

# Error rates
rate(kafka_producer_messages_total{status="error"}[5m])
rate(kafka_consumer_messages_total{status="error"}[5m])

# Latency
histogram_quantile(0.95, rate(kafka_producer_send_duration_seconds_bucket[5m]))
histogram_quantile(0.95, rate(kafka_consumer_processing_duration_seconds_bucket[5m]))
```

## 📋 Checklist Trước Khi Chạy

- [ ] Kafka container đang chạy (`docker-compose up -d kafka`)
- [ ] Install dependencies cho cả producer và consumer
- [ ] Kiểm tra ports: 9092 (Kafka), 3001 (Producer metrics), 3002 (Consumer metrics)
- [ ] Kiểm tra Tempo và Prometheus nếu cần tracing và metrics
- [ ] Mở 2 terminal: 1 cho producer, 1 cho consumer

## 🎯 Best Practices

1. **Luôn khởi động consumer trước producer** để đảm bảo không mất messages
2. **Sử dụng environment variables** cho configuration
3. **Monitor metrics** thường xuyên để detect issues
4. **Use proper error handling** và logging
5. **Test with different message types** để verify tracing
6. **Check health endpoints** cho monitoring

## 📞 Support

Nếu gặp issues:
1. Kiểm tra logs của Kafka container
2. Xem metrics endpoints để debug
3. Kiểm tra traces trong Tempo/Grafana
4. Review configuration trong file README

---

**Note**: Demo này được thiết kế cho development environment. Cho production, hãy xem xét:
- Security (TLS/SASL)
- Error handling và retry logic
- Performance optimization
- Resource limits và scaling
