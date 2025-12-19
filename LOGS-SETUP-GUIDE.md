# 📝 Hướng Dẫn Setup Logs với OpenTelemetry Collector → Loki → Grafana

## 🎯 Tổng Quan Kiến Trúc

```
┌─────────────┐     OTLP      ┌──────────────────┐
│   Producer  │───────────────▶│                  │
│  (Node.js)  │   gRPC:4317   │  OpenTelemetry   │
└─────────────┘                │    Collector     │
                               │                  │
┌─────────────┐     OTLP      │  ┌────────────┐  │
│   Consumer  │───────────────▶│  │ Receivers  │  │
│  (Node.js)  │   gRPC:4317   │  │  - OTLP    │  │
└─────────────┘                │  └────────────┘  │
                               │         │        │
                               │  ┌──────▼──────┐ │
                               │  │ Processors  │ │
                               │  │  - Batch    │ │
                               │  │  - Resource │ │
                               │  └─────────────┘ │
                               │         │        │
                               │  ┌──────▼──────┐ │
                               │  │  Exporters  │ │
                               │  │  - Loki     │ │───▶ Loki:3100
                               │  │  - Tempo    │ │───▶ Tempo:4317
                               │  │  - Prometheus│─────▶ Prometheus:9090
                               │  └─────────────┘ │
                               └──────────────────┘
                                         │
                               ┌─────────▼─────────┐
                               │     Grafana       │
                               │  - Logs (Loki)    │
                               │  - Traces (Tempo) │
                               │  - Metrics (Prom) │
                               └───────────────────┘
```

## 🚀 Setup Bước Theo Bước

### Bước 1: Cài Dependencies Mới

```bash
# Producer
cd code/producer
npm install

# Consumer  
cd code/consumer
npm install
```

**Dependencies mới được thêm:**
- `@opentelemetry/api-logs` - API để logging
- `@opentelemetry/exporter-logs-otlp-grpc` - Export logs qua OTLP
- `@opentelemetry/sdk-logs` - SDK cho log processing

### Bước 2: Khởi Động Stack

```bash
# Từ thư mục gốc
docker-compose up -d

# Kiểm tra tất cả containers
docker-compose ps
```

**Bạn sẽ thấy:**
```
✅ kafka-broker
✅ kafka-exporter
✅ otel-collector      ← MỚI!
✅ prometheus
✅ tempo
✅ grafana
✅ loki
```

### Bước 3: Verify OTel Collector

```bash
# Check health
curl http://localhost:13133/

# Check metrics của collector itself
curl http://localhost:8888/metrics

# Xem logs của collector
docker-compose logs -f otel-collector
```

**Expected output:**
```
Everything is ready. Begin running and processing data.
```

### Bước 4: Chạy Producer và Consumer

**Terminal 1 - Consumer:**
```bash
cd code/consumer
npm start
```

**Terminal 2 - Producer:**
```bash
cd code/producer
npm start
```

**Bạn sẽ thấy logs:**
```
🔍 OpenTelemetry initialized successfully
📊 Service: kafka-producer
🌐 Environment: development
📡 OTLP Endpoint: localhost:4317
📝 Logs enabled: YES (via OTLP → OTel Collector → Loki)
```

### Bước 5: Verify Logs Đến Loki

```bash
# Check logs stats trong Loki
curl -s http://localhost:3100/loki/api/v1/label | jq

# Query logs từ Loki
curl -G -s "http://localhost:3100/loki/api/v1/query" \
  --data-urlencode 'query={service_name="kafka-producer"}' | jq
```

## 📊 Visualize Logs trong Grafana

### Bước 1: Mở Grafana

```
http://localhost:3000
```

### Bước 2: Thêm Loki Data Source (nếu chưa có)

1. Click **Configuration** (⚙️) → **Data Sources**
2. Click **Add data source**
3. Chọn **Loki**
4. Cấu hình:
   - **Name**: Loki
   - **URL**: `http://loki:3100`
   - Click **Save & Test**

### Bước 3: Explore Logs

1. Click **Explore** (🧭)
2. Chọn **Loki** data source
3. Query builder:

#### Query 1: Tất cả logs từ Producer
```logql
{service_name="kafka-producer"}
```

#### Query 2: Tất cả logs từ Consumer
```logql
{service_name="kafka-consumer"}
```

#### Query 3: Chỉ ERROR logs
```logql
{service_name=~"kafka-.*"} |= "ERROR"
```

#### Query 4: Logs có trace_id (correlated)
```logql
{service_name=~"kafka-.*"} | json | trace_id != ""
```

#### Query 5: Filter theo message type
```logql
{service_name="kafka-producer"} | json | message_type="welcome"
```

### Bước 4: Tạo Dashboard

1. Click **+** → **Dashboard** → **Add new panel**
2. Chọn **Loki** data source
3. Query:
```logql
sum(count_over_time({service_name=~"kafka-.*"}[1m])) by (service_name)
```
4. Visualization: **Time series** hoặc **Logs**
5. Panel title: "Kafka Logs Rate by Service"
6. Click **Apply**

## 🔍 Useful LogQL Queries

### Log Volume Over Time
```logql
sum(rate({service_name=~"kafka-.*"}[5m])) by (service_name)
```

### Error Rate
```logql
sum(rate({service_name=~"kafka-.*"} |= "ERROR" [5m])) by (service_name)
```

### Messages Sent/Received
```logql
{service_name="kafka-producer"} |= "Message sent successfully" | json
```

### Top Errors
```logql
{service_name=~"kafka-.*", level="ERROR"} | json | line_format "{{.message}}"
```

### Logs with Trace Context (Correlation)
```logql
{service_name=~"kafka-.*"} | json | trace_id != "" | line_format "TraceID: {{.trace_id}} - {{.message}}"
```

## 🎨 Advanced: Correlate Logs ↔ Traces

### Trong Grafana Explore:

1. **Query logs** với trace_id:
```logql
{service_name="kafka-producer"} | json | trace_id != ""
```

2. Click vào một log entry
3. Click **Show trace** button
4. Grafana sẽ tự động query Tempo với trace_id đó
5. Bạn sẽ thấy full distributed trace!

### Hoặc ngược lại - từ Trace → Logs:

1. Explore → Tempo
2. Search traces
3. Click vào một trace
4. Grafana sẽ hiển thị related logs từ Loki

## 🧪 Test Scenarios

### Test 1: Basic Logging
```bash
# Producer
cd code/producer
npm start

# Check logs trong Grafana:
{service_name="kafka-producer"}
```

**Expected**: Thấy 3 messages (welcome, info, status)

### Test 2: Streaming với High Volume
```bash
# Producer streaming
cd code/producer
npm run stream

# Query trong Grafana:
rate({service_name="kafka-producer"}[1m])
```

**Expected**: Log rate tăng lên ~0.5 logs/second

### Test 3: Error Logs
```bash
# Stop Kafka để trigger errors
docker-compose stop kafka

# Start producer
npm start

# Query errors:
{service_name="kafka-producer", level="ERROR"}
```

**Expected**: Thấy connection errors

### Test 4: Correlated Logs + Traces
```bash
# Start producer và consumer
npm start  # cả 2

# Query trong Grafana:
{service_name=~"kafka-.*"} | json | trace_id != ""
```

**Expected**: 
- Click vào log → Show trace
- Thấy full trace từ producer → kafka → consumer

## 📈 Monitoring OTel Collector

### Metrics của Collector
```bash
# Collector's own metrics
curl http://localhost:8888/metrics | grep otelcol
```

### Key Metrics to Watch:
- `otelcol_receiver_accepted_log_records` - Logs received
- `otelcol_exporter_sent_log_records` - Logs sent to Loki
- `otelcol_exporter_send_failed_log_records` - Failed exports

### Grafana Dashboard cho Collector

Query:
```promql
# Log records received
rate(otelcol_receiver_accepted_log_records_total[5m])

# Log records sent to Loki
rate(otelcol_exporter_sent_log_records_total{exporter="loki"}[5m])

# Export failures
rate(otelcol_exporter_send_failed_log_records_total[5m])
```

## 🐛 Troubleshooting

### Issue 1: Logs không xuất hiện trong Loki

**Check:**
```bash
# 1. Verify OTel Collector đang nhận logs
docker-compose logs otel-collector | grep "log_records"

# 2. Check Loki health
curl http://localhost:3100/ready

# 3. Query Loki directly
curl -G http://localhost:3100/loki/api/v1/label
```

**Solution:**
- Restart OTel Collector: `docker-compose restart otel-collector`
- Check firewall/ports: 4317, 3100
- Verify otel-collector-config.yaml syntax

### Issue 2: Dependencies Install Failed

**Error:**
```
npm ERR! Could not resolve dependency
```

**Solution:**
```bash
# Clear cache và reinstall
rm -rf node_modules package-lock.json
npm cache clean --force
npm install
```

### Issue 3: OTel Collector Connection Refused

**Error trong app:**
```
Failed to export via OTLP: connect ECONNREFUSED localhost:4317
```

**Solution:**
```bash
# Check collector running
docker-compose ps otel-collector

# Check port
netstat -ano | findstr :4317

# Restart collector
docker-compose restart otel-collector
```

### Issue 4: Logs có nhưng missing labels

**Symptom**: Logs xuất hiện nhưng không có service_name, level, etc.

**Solution**: Update otel-collector-config.yaml:
```yaml
exporters:
  loki:
    endpoint: http://loki:3100/loki/api/v1/push
    labels:
      attributes:
        service.name: "service_name"   # Map OpenTelemetry attribute
        level: "level"
```

## 📝 Configuration Files

### otel-collector-config.yaml Key Sections

```yaml
receivers:
  otlp:
    protocols:
      grpc:
        endpoint: 0.0.0.0:4317  # ← Applications connect here

exporters:
  loki:
    endpoint: http://loki:3100/loki/api/v1/push  # ← Sends to Loki
    labels:
      attributes:
        service.name: "service_name"
        level: "level"

service:
  pipelines:
    logs:
      receivers: [otlp]       # Receive from apps
      processors: [batch]      # Batch for efficiency
      exporters: [loki]        # Export to Loki
```

## 🎓 Best Practices

### 1. Structured Logging
```javascript
// Good ✅
logStructured('info', 'Message sent', {
  topic: 'demo-messages',
  message_type: 'welcome',
  duration_ms: 123
});

// Bad ❌  
console.log('Message sent to demo-messages');
```

### 2. Include Trace Context
Logs tự động có trace_id khi sử dụng OpenTelemetry SDK

### 3. Use Labels Wisely
Labels trong Loki create separate streams → don't overuse!

**Good labels:**
- service_name
- level
- environment

**Bad labels:**
- user_id (high cardinality)
- message_id (unique per log)

### 4. Sampling for High Volume
```yaml
# otel-collector-config.yaml
processors:
  probabilistic_sampler:
    sampling_percentage: 10  # Sample 10% of logs
```

## ✅ Verification Checklist

- [ ] OTel Collector running: `docker-compose ps otel-collector`
- [ ] Collector receiving logs: `docker-compose logs otel-collector`
- [ ] Loki receiving logs: `curl http://localhost:3100/loki/api/v1/label`
- [ ] Grafana can query Loki: Explore → Loki → Query
- [ ] Logs have proper labels: service_name, level, etc.
- [ ] Trace correlation working: Log → Show Trace
- [ ] No errors in collector: `docker-compose logs otel-collector | grep ERROR`

## 🚀 Next Steps

1. **Create Alerts** trong Loki/Grafana
2. **Add log-based metrics** trong OTel Collector
3. **Configure retention** trong Loki
4. **Set up log aggregation** rules
5. **Add more structured fields** trong application logs

---

**Chúc bạn thành công với OpenTelemetry Logs!** 🎉
