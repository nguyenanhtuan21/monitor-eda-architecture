# 🚀 Kafka Demo with Complete Monitoring Stack

Hệ thống Kafka demo với tích hợp monitoring hoàn chỉnh bao gồm Prometheus, Grafana, Tempo và OpenTelemetry.

## 📋 Mục lục

- [🏗️ Kiến trúc hệ thống](#kiến-trúc-hệ-thống)
- [🚀 Quick Start](#quick-start)
- [📦 Components](#components)
- [💻 Code Examples](#code-examples)
- [📊 Monitoring](#monitoring)
- [🔧 Configuration](#configuration)
- [🧪 Testing](#testing)
- [🔍 Troubleshooting](#troubleshooting)

## 🏗️ Kiến trúc hệ thống

```
┌─────────────────────────────────────────────────────────────────┐
│                    KAFKA DEMO STACK                            │
├─────────────────────────────────────────────────────────────────┤
│                                                                 │
│  ┌─────────────┐    ┌──────────────┐    ┌─────────────────┐   │
│  │   PRODUCER  │    │   CONSUMER   │    │  KAFKA BROKER   │   │
│  │             │    │              │    │                 │   │
│  │ Node.js App │◄──►│ Node.js App  │◄──►│  Apache Kafka   │   │
│  │ + Telemetry │    │ + Telemetry  │    │ + JMX Exporter  │   │
│  └─────────────┘    └──────────────┘    └─────────────────┘   │
│         │                    │                    │            │
│         └────────────────────┼────────────────────┘            │
│                              │                                │
│  ┌─────────────────────────────────────────────────────────────┐ │
│  │              FULL OBSERVABILITY STACK                      │ │
│  │                                                             │ │
│  │ ┌──────────┐ ┌──────────┐ ┌──────────┐ ┌──────────┐ ┌────┐ │ │
│  │ │Prometheus│ │ Grafana  │ │  Tempo   │ │   Loki   │ │JMX │ │ │
│  │ │ (Metrics)│ │(Dashbrd) │ │ (Traces) │ │  (Logs)  │ │Exp │ │ │
│  │ └──────────┘ └──────────┘ └──────────┘ └──────────┘ └────┘ │ │
│  │      ▲            ▲            ▲            ▲          ▲    │ │
│  │      │            │            │            │          │    │ │
│  │      └────────────┴────────────┴────────────┴──────────┘    │ │
│  │                   Complete Observability:                   │ │
│  │           📊 Metrics  🔍 Traces  📝 Logs (NEW!)            │ │
│  └─────────────────────────────────────────────────────────────┘ │
└─────────────────────────────────────────────────────────────────┘
```

## 🚀 Quick Start

### 1. Khởi động hệ thống
```bash
# Clone và vào thư mục project
git clone <repository-url>
cd kafka

# Khởi động tất cả services
docker-compose up -d

# Kiểm tra status
docker-compose ps
```

### 2. Cài đặt dependencies
```bash
# Producer dependencies
cd code-demo/producer
npm install

# Consumer dependencies  
cd ../consumer
npm install

# Quay lại thư mục gốc
cd ../..
```

### 3. Chạy demo
```bash
# Terminal 1: Chạy consumer
cd code-demo/consumer
npm run telemetry

# Terminal 2: Chạy producer (gửi messages)
cd ../producer
npm run telemetry
```

### 4. Xem monitoring
- **Grafana Dashboard**: http://localhost:3000 (admin/admin)
- **Prometheus**: http://localhost:9090
- **Tempo Traces**: http://localhost:3200

## 📦 Components

### Core Components
- **Kafka Broker**: `apache/kafka:latest` tại port `9092`
- **Zookeeper**: `confluentinc/cp-zookeeper:latest` tại port `2181`
- **Kafka UI**: `provectuslabs/kafka-ui:latest` tại port `8080`

### Monitoring Stack
- **Prometheus**: Metrics collection tại port `9090`
- **Grafana**: Visualization dashboard tại port `3000`
- **Tempo**: Distributed tracing tại port `3200`
- **Loki**: Log aggregation tại port `3100` ✨ **NEW!**
- **Promtail**: Log shipper tại port `9080` ✨ **NEW!**
- **JMX Exporter**: Kafka metrics tại port `9308`

### Applications
- **Producer**: Node.js app với telemetry tại port `3001` (metrics)
- **Consumer**: Node.js app với telemetry tại port `3002` (metrics)

## 💻 Code Examples

### Producer Usage

```bash
# Basic demo (gửi 3 messages)
npm start

# Gửi single message
npm run single "Hello Kafka!"

# Streaming messages (mỗi 2 giây)
npm run stream

# Với telemetry
npm run telemetry

# Development mode
npm run dev
```

### Consumer Usage

```bash
# Lắng nghe messages mới
npm start

# Đọc từ đầu topic
npm run from-beginning

# Batch processing
npm run batch

# Manual commit
npm run manual

# Với telemetry
npm run telemetry

# Development mode
npm run dev
```

### Advanced Examples

```javascript
// Producer - Custom message
const message = {
  key: 'custom-key',
  value: JSON.stringify({
    id: Date.now(),
    message: 'Custom message',
    type: 'custom',
    metadata: { source: 'api', version: '1.0' }
  }),
  headers: {
    'correlation-id': 'uuid-here',
    'source': 'api-service'
  }
};

await producer.send({
  topic: 'demo-messages',
  messages: [message]
});
```

```javascript
// Consumer - Custom processing
consumer.run({
  eachMessage: async ({ topic, partition, message }) => {
    const data = JSON.parse(message.value);
    
    // Business logic
    if (data.type === 'urgent') {
      await processUrgentMessage(data);
    } else {
      await processNormalMessage(data);
    }
  }
});
```

## 📊 Monitoring

### Metrics Endpoints

| Service | Endpoint | Port | Metrics |
|---------|----------|-------|---------|
| Producer | `http://localhost:3001/metrics` | 3001 | Messages sent, latency, connection |
| Consumer | `http://localhost:3002/metrics` | 3002 | Messages consumed, processing time, lag |
| Kafka JMX | `http://localhost:9308/metrics` | 9308 | Broker metrics, topic metrics |

### Available Metrics

#### Producer Metrics
```prometheus
kafka_producer_messages_total{topic, message_type, status}
kafka_producer_send_duration_seconds{topic, message_type}
kafka_producer_connection_status
```

#### Consumer Metrics
```prometheus
kafka_consumer_messages_total{topic, message_type, status}
kafka_consumer_processing_duration_seconds{topic, message_type}
kafka_consumer_lag{topic, partition}
kafka_consumer_connection_status
```

#### Kafka Broker Metrics
```prometheus
kafka_server_brokertopicmetrics_messagesin_total
kafka_server_brokertopicmetrics_bytesout_total
kafka_log_log_size
```

### Grafana Dashboards

Access Grafana tại http://localhost:3000:

1. **Kafka Overview**: Tổng quan hệ thống
2. **Producer Metrics**: Chi tiết producer performance
3. **Consumer Metrics**: Chi tiết consumer performance  
4. **Kafka Broker**: Broker và JMX metrics

### Distributed Tracing

Traces được collect bởi Tempo và có thể view tại:
- **Tempo UI**: http://localhost:3200
- **Grafana Trace**: http://localhost:3000/explore

**Span Types**:
- `kafka.producer.send.{type}`: Producer send operations
- `consumer.processMessage`: Consumer message processing
- `consumer.process.{type}`: Type-specific processing

## 🔧 Configuration

### Environment Variables

```bash
# Service Configuration
SERVICE_NAME=kafka-producer  # hoặc kafka-consumer
SERVICE_VERSION=1.0.0
ENVIRONMENT=development

# Telemetry
TEMPO_ENDPOINT=http://localhost:4317
ENABLE_METRICS=true
PRODUCER_METRICS_PORT=3001
CONSUMER_METRICS_PORT=3002

# Sampling
SAMPLING_TYPE=traceidratio
SAMPLING_RATIO=1.0
```

### Kafka Configuration

```bash
# Broker connection
BROKERS=localhost:9092

# Topic configuration
TOPIC_NAME=demo-messages
PARTITIONS=1
REPLICATION_FACTOR=1

# Consumer group
CONSUMER_GROUP=demo-consumer-group
```

### Custom Configuration

Edit `code-demo/telemetry-config.js` cho advanced settings:
```javascript
module.exports = {
  serviceName: 'custom-service',
  sampling: {
    type: 'parentbased_traceidratio',
    ratio: 0.1 // 10% sampling
  },
  // ... other configs
};
```

## 🧪 Testing

### Automated Test

```bash
# Run comprehensive test
node code-demo/test-telemetry.js
```

Test script sẽ:
1. Kiểm tra Kafka topic
2. Verify metrics endpoints
3. Gửi test messages
4. Validate traces và metrics

### Manual Testing

```bash
# 1. Test Kafka connection
docker exec kafka kafka-topics --bootstrap-server localhost:9092 --list

# 2. Test producer
cd code-demo/producer
npm run telemetry single "Test message"

# 3. Test consumer (separate terminal)
cd code-demo/consumer  
npm run telemetry

# 4. Check metrics
curl http://localhost:3001/metrics
curl http://localhost:3002/metrics
curl http://localhost:9308/metrics

# 5. Check traces
curl http://localhost:3200/api/search?q=service.name=kafka-producer
```

## 🔍 Troubleshooting

### Common Issues

#### Services không start
```bash
# Check containers
docker-compose ps

# Check logs
docker-compose logs kafka
docker-compose logs prometheus
docker-compose logs grafana
```

#### Kafka connection errors
```bash
# Check Kafka health
docker exec kafka kafka-broker-api-versions --bootstrap-server localhost:9092

# Check topic
docker exec kafka kafka-topics --bootstrap-server localhost:9092 --describe --topic demo-messages
```

#### Metrics không xuất hiện
```bash
# Check endpoints
curl http://localhost:3001/metrics
curl http://localhost:3002/metrics

# Check Prometheus targets
curl http://localhost:9090/targets
```

#### Traces không hiển thị
```bash
# Check Tempo connection
curl http://localhost:3200/api/search

# Check Tempo logs
docker-compose logs tempo
```

### Debug Mode

```bash
# Enable debug logging
OTEL_LOG_LEVEL=debug npm run telemetry

# Check configuration
node -e "console.log(require('./code-demo/telemetry-config.js'))"
```

### Reset System

```bash
# Stop all services
docker-compose down

# Remove volumes (xóa data)
docker-compose down -v

# Restart fresh
docker-compose up -d
```

## 📚 Documentation

- **Loki Integration Guide**: `LOKI-GUIDE.md` ✨ **NEW!** - Complete guide cho log aggregation
- **Telemetry Guide**: `code-demo/README-TELEMETRY.md`
- **Producer Documentation**: `code-demo/producer/README.md`
- **Consumer Documentation**: `code-demo/consumer/README.md`
- **Telemetry Config**: `code-demo/telemetry-config.js`

### 📝 Logs & Observability (NEW!)

Hệ thống giờ đã có **complete observability** với centralized logging:

**Accessing Logs**:
1. Mở Grafana: http://localhost:3000
2. Navigate to **Explore**
3. Select **Loki** datasource
4. Query logs bằng LogQL

**Quick LogQL Examples**:
```logql
# All producer logs
{service="kafka-producer"}

# Error logs only
{service="kafka-consumer"} | json | level="ERROR"

# Logs for specific trace
{service="kafka-producer"} | json | trace_id="<TRACE_ID>"
```

**Features**:
- ✅ Structured JSON logging với trace correlation
- ✅ 7-day log retention
- ✅ Log-to-trace navigation (click trace_id → view trace)
- ✅ LogQL queries cho advanced filtering
- ✅ Automatic Docker log aggregation via Promtail

**Xem chi tiết**: `LOKI-GUIDE.md` cho comprehensive documentation

## 🔗 Useful Links

- [Apache Kafka Documentation](https://kafka.apache.org/documentation/)
- [OpenTelemetry Documentation](https://opentelemetry.io/docs/)
- [Prometheus Documentation](https://prometheus.io/docs/)
- [Grafana Documentation](https://grafana.com/docs/)
- [Tempo Documentation](https://grafana.com/docs/tempo/)
- [KafkaJS Documentation](https://kafka.js.org/docs/)

## 🤝 Contributing

1. Fork project
2. Create feature branch
3. Make changes
4. Test với `npm test`
5. Submit pull request

## 📄 License

MIT License - xem file LICENSE để biết chi tiết.

---

**Happy Kafka-ing! 🎉**

Nếu có bất kỳ questions hay issues, đừng ngần ngại mở issue hoặc liên hệ team support.
