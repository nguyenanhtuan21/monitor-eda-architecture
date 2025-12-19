# Grafana Loki Integration Guide

## 📝 Tổng Quan

Grafana Loki đã được tích hợp vào stack để cung cấp **centralized log aggregation** và **log-trace correlation**. Đây là thành phần thứ 3 trong bộ ba **full observability**:

```
📊 Metrics  → Prometheus → Grafana
🔍 Traces   → Tempo → Grafana  
📝 Logs     → Loki → Grafana
```

## 🏗️ Architecture

```
┌─────────────────────────────────────────────────────────┐
│                  APPLICATION LAYER                       │
├─────────────────────────────────────────────────────────┤
│  Producer (Node.js)          Consumer (Node.js)         │
│       ↓                             ↓                    │
│  JSON Logs                     JSON Logs                │
│  (stdout)                      (stdout)                  │
└────────────┬──────────────────────┬─────────────────────┘
             ↓                      ↓
┌─────────────────────────────────────────────────────────┐
│                   DOCKER LAYER                           │
├─────────────────────────────────────────────────────────┤
│  Container Logs                                          │
│  /var/lib/docker/containers/...                         │
└────────────┬────────────────────────────────────────────┘
             ↓
┌─────────────────────────────────────────────────────────┐
│                  PROMTAIL (Log Shipper)                  │
├─────────────────────────────────────────────────────────┤
│  • Scrapes Docker logs                                   │
│  • Parses JSON structure                                 │
│  • Extracts labels (service, level, trace_id)           │
│  • Adds metadata (environment, project)                  │
└────────────┬────────────────────────────────────────────┘
             ↓
┌─────────────────────────────────────────────────────────┐
│                  LOKI (Log Storage)                      │
├─────────────────────────────────────────────────────────┤
│  • Stores logs with labels                               │
│  • 7-day retention                                       │
│  • Indexes by labels (not full-text)                     │
│  • Compaction & cleanup                                  │
└────────────┬────────────────────────────────────────────┘
             ↓
┌─────────────────────────────────────────────────────────┐
│                  GRAFANA (Query UI)                      │
├─────────────────────────────────────────────────────────┤
│  • LogQL queries                                         │
│  • Log-Trace correlation (via trace_id)                 │
│  • Dashboards & alerting                                │
└─────────────────────────────────────────────────────────┘
```

## 🚀 Quick Start

### 1. Khởi động Stack với Loki

```bash
# Start tất cả services (bao gồm Loki + Promtail)
docker-compose up -d

# Kiểm tra services running
docker-compose ps

# Xem logs của Loki
docker-compose logs -f loki

# Xem logs của Promtail
docker-compose logs -f promtail
```

### 2. Verify Loki Running

```bash
# Health check
curl http://localhost:3100/ready

# Metrics endpoint
curl http://localhost:3100/metrics

# Query API
curl http://localhost:3100/loki/api/v1/labels
```

### 3. Configure Loki Datasource trong Grafana

**Option A: Auto-provisioning** (Recommended)
- Datasource sẽ được tự động add nếu có provisioning config

**Option B: Manual Setup**
1. Mở Grafana: http://localhost:3000
2. Navigate: **Configuration** → **Data Sources**
3. Click **Add data source**
4. Chọn **Loki**
5. Cấu hình:
   - **Name**: `Loki`
   - **URL**: `http://loki:3100`
   - **Access**: Server (default)
6. Click **Save & Test**

### 4. Test Log Flow

```bash
# Terminal 1: Start consumer
cd code/consumer
node consumer.js

# Terminal 2: Start producer (streaming mode)
cd code/producer
node producer.js stream 2000
```

Sau đó kiểm tra logs trong Grafana Explore.

## 🔍 LogQL Queries

### Basic Queries

```logql
# 1. Tất cả logs từ producer
{service="kafka-producer"}

# 2. Tất cả logs từ consumer
{service="kafka-consumer"}

# 3. Tất cả logs từ Kafka broker
{service="kafka-broker"}

# 4. Logs theo level
{service="kafka-producer"} | json | level="ERROR"
{service="kafka-consumer"} | json | level="INFO"

# 5. Logs theo message type
{service="kafka-producer"} | json | message_type="stream"
{service="kafka-consumer"} | json | message_type="welcome"
```

### Advanced Queries

```logql
# 1. Error rate trong 5 phút
rate({service="kafka-producer"} | json | level="ERROR" [5m])

# 2. Message throughput
rate({service="kafka-producer"} |= "sent successfully" [1m])

# 3. Logs có duration > 100ms
{service="kafka-consumer"} | json | duration_ms > 100

# 4. Logs cho một trace_id cụ thể
{service="kafka-producer"} | json | trace_id="abc123def456"

# 5. Top error messages
topk(10, sum by (error_message) (
  count_over_time({service="kafka-consumer"} | json | level="ERROR" [1h])
))

# 6. Average processing duration
avg_over_time({service="kafka-consumer"} 
  | json 
  | unwrap duration_ms [5m])

# 7. Logs trong khoảng thời gian cụ thể
{service="kafka-producer"} 
  | json 
  | timestamp >= "2025-12-15T00:00:00Z"
```

### Log-Trace Correlation

```logql
# Find logs for a specific trace
{service="kafka-producer"} | json | trace_id="<TRACE_ID_FROM_TEMPO>"
```

**Trong Grafana UI**:
1. Tìm log entry có `trace_id`
2. Click vào trace_id link
3. Grafana sẽ mở Tempo trace view với trace đó

## 📊 Structured Log Format

### Producer Log Format

```json
{
  "timestamp": "2025-12-15T09:00:00.000Z",
  "level": "INFO",
  "service": "kafka-producer",
  "message": "Message sent successfully",
  "trace_id": "abc123def456",
  "span_id": "xyz789",
  "topic": "demo-messages",
  "message_type": "stream",
  "message_key": "stream-message-1",
  "duration_ms": 45.2,
  "status": "success",
  "payload_size_bytes": 256
}
```

### Consumer Log Format

```json
{
  "timestamp": "2025-12-15T09:00:00.100Z",
  "level": "INFO",
  "service": "kafka-consumer",
  "message": "Message processed successfully",
  "trace_id": "abc123def456",
  "span_id": "def456",
  "topic": "demo-messages",
  "partition": 0,
  "offset": "12345",
  "message_type": "stream",
  "message_key": "stream-message-1",
  "message_id": 1,
  "duration_ms": 12.5,
  "status": "success",
  "payload_size_bytes": 256
}
```

### Error Log Format

```json
{
  "timestamp": "2025-12-15T09:00:01.000Z",
  "level": "ERROR",
  "service": "kafka-consumer",
  "message": "Failed to process message",
  "trace_id": "error123",
  "span_id": "err456",
  "topic": "demo-messages",
  "partition": 0,
  "offset": "12346",
  "duration_ms": 5.3,
  "status": "error",
  "error_message": "Unexpected token in JSON",
  "error_name": "SyntaxError",
  "error_stack": "SyntaxError: Unexpected token...",
  "raw_message": "{invalid json}"
}
```

## 📈 Grafana Dashboards

### Dashboard 1: Application Logs Overview

**Panels**:
1. **Log Volume** (Time series)
   ```logql
   sum(rate({environment="development"}[1m])) by (service)
   ```

2. **Error Rate** (Time series)
   ```logql
   sum(rate({environment="development"} | json | level="ERROR" [5m])) by (service)
   ```

3. **Top Services by Log Count** (Stat/Bar gauge)
   ```logql
   topk(5, sum(count_over_time({environment="development"}[1h])) by (service))
   ```

4. **Recent Errors** (Logs panel)
   ```logql
   {environment="development"} | json | level="ERROR"
   ```

### Dashboard 2: Kafka Operations

**Panels**:
1. **Producer Message Rate** (Time series)
   ```logql
   sum(rate({service="kafka-producer"} |= "sent successfully" [1m]))
   ```

2. **Consumer Processing Rate** (Time series)
   ```logql
   sum(rate({service="kafka-consumer"} |= "processed successfully" [1m]))
   ```

3. **Average Processing Duration** (Time series)
   ```logql
   avg_over_time({service="kafka-consumer"} 
     | json 
     | unwrap duration_ms [5m])
   ```

4. **Error Logs** (Table)
   ```logql
   {service=~"kafka-.*"} | json | level="ERROR"
   ```

### Dashboard 3: Trace Correlation

**Setup Derived Fields** (in Loki datasource):
1. Go to: **Configuration** → **Data Sources** → **Loki**
2. Scroll to **Derived fields**
3. Add field:
   - **Name**: `trace_id`
   - **Regex**: `"trace_id":"([^"]+)"`
   - **URL**: `${__value.raw}`
   - **Internal link**: Tempo datasource
   - **Query**: `${__value.raw}`

Bây giờ khi click vào trace_id trong logs → sẽ mở trace trong Tempo!

## 🔧 Configuration Files

### loki-config.yaml

Key configurations:
- **Retention**: 7 days (`168h`)
- **Storage**: Filesystem (`/tmp/loki`)
- **Schema**: `v11` with `boltdb-shipper`
- **Compaction**: Enabled for cleanup
- **Limits**: 10MB ingestion rate

### promtail-config.yaml

Key configurations:
- **Scraping**: Docker containers via Docker socket
- **Network filter**: `kafka-r1_kafka-network`
- **Pipeline stages**:
  1. JSON parsing (extract fields)
  2. Regex parsing (fallback for text logs)
  3. Timestamp extraction
  4. Label extraction
- **Labels**: `service`, `level`, `trace_id`, `message_type`, `status`

## 🐛 Troubleshooting

### Issue 1: Loki không nhận logs

**Symptoms**: Không thấy logs trong Grafana

**Solutions**:
```bash
# 1. Check Loki health
curl http://localhost:3100/ready

# 2. Check Promtail logs
docker-compose logs promtail

# 3. Check Promtail targets
curl http://localhost:9080/targets

# 4. Verify containers in network
docker network inspect kafka-r1_kafka-network

# 5. Check Loki ingestion
curl http://localhost:3100/metrics | grep loki_distributor
```

### Issue 2: Promtail không scrape được Docker logs

**Symptoms**: Promtail running nhưng không có logs

**Solutions**:
```bash
# 1. Check Docker socket mount
docker inspect promtail | grep -A 5 Mounts

# 2. Verify Docker API access (Windows)
# Ensure Docker Desktop has "Expose daemon on tcp://localhost:2375" enabled
# hoặc use named pipe: //./pipe/docker_engine

# 3. Check Promtail config
docker exec promtail cat /etc/promtail/promtail-config.yaml

# 4. Restart Promtail
docker-compose restart promtail
```

### Issue 3: Logs không parse được JSON

**Symptoms**: Logs hiển thị nhưng không có labels

**Solutions**:
1. Verify log format là valid JSON
2. Check console.log output từ application
3. Update pipeline stages trong `promtail-config.yaml`
4. Test JSON parsing:
   ```bash
   echo '{"level":"info","message":"test"}' | jq .
   ```

### Issue 4: Trace correlation không hoạt động

**Symptoms**: Click trace_id không mở Tempo

**Solutions**:
1. Verify Derived Fields configuration
2. Check regex pattern match trace_id format
3. Ensure Tempo datasource configured
4. Test trace_id extraction:
   ```logql
   {service="kafka-producer"} | json | trace_id != ""
   ```

### Issue 5: High memory usage

**Symptoms**: Loki container dùng nhiều RAM

**Solutions**:
1. Reduce retention period
2. Adjust cache size in `loki-config.yaml`:
   ```yaml
   query_range:
     results_cache:
       cache:
         embedded_cache:
           max_size_mb: 50  # Giảm từ 100
   ```
3. Enable log sampling
4. Limit ingestion rate

## 📊 Monitoring Loki Itself

### Loki Metrics

```bash
# Ingestion rate
curl -s http://localhost:3100/metrics | grep loki_distributor_bytes_received_total

# Query performance
curl -s http://localhost:3100/metrics | grep loki_query_duration_seconds

# Storage metrics
curl -s http://localhost:3100/metrics | grep loki_ingester_chunks
```

### Promtail Metrics

```bash
# Targets discovered
curl -s http://localhost:9080/metrics | grep promtail_targets_active

# Lines sent
curl -s http://localhost:9080/metrics | grep promtail_sent_entries_total

# Errors
curl -s http://localhost:9080/metrics | grep promtail_dropped_entries_total
```

## 🎯 Best Practices

### 1. Log Structure
✅ **DO**: Use JSON structured logging
✅ **DO**: Include trace_id for correlation
✅ **DO**: Add meaningful labels (service, level, type)
✅ **DO**: Include context (topic, partition, offset)

❌ **DON'T**: Log raw objects without JSON.stringify
❌ **DON'T**: Use too many unique label values (cardinality explosion)
❌ **DON'T**: Log sensitive data (passwords, tokens)

### 2. Label Strategy
- **High cardinality labels** (avoid): user_id, session_id, message_id
- **Good labels**: service, environment, level, message_type, status
- **Use log lines for unique values**, not labels

### 3. Query Optimization
- Always start with label selectors: `{service="kafka-producer"}`
- Use filters before parsing: `|= "error"` before `| json`
- Limit time range for heavy queries
- Use aggregations (`rate`, `count_over_time`) for metrics

### 4. Retention Management
- Set appropriate retention based on needs
- Monitor storage usage
- Enable compaction
- Archive old logs if needed

## 🚀 Advanced Features

### Log Sampling

Nếu cần giảm log volume, thêm vào `promtail-config.yaml`:

```yaml
pipeline_stages:
  - match:
      selector: '{service="kafka-producer"} |= "sent successfully"'
      stages:
        - sampling:
            rate: 0.1  # Chỉ giữ 10% logs
```

### Multi-line Logs

Cho stack traces:

```yaml
pipeline_stages:
  - multiline:
      firstline: '^\d{4}-\d{2}-\d{2}'
      max_wait_time: 3s
```

### Log Parsing với Regex

```yaml
pipeline_stages:
  - regex:
      expression: '^(?P<timestamp>\S+) (?P<level>\S+) (?P<message>.*)$'
  - labels:
      level:
  - timestamp:
      source: timestamp
      format: RFC3339
```

## 📚 Resources

- **Loki Documentation**: https://grafana.com/docs/loki/latest/
- **LogQL Reference**: https://grafana.com/docs/loki/latest/logql/
- **Promtail Configuration**: https://grafana.com/docs/loki/latest/clients/promtail/configuration/
- **Best Practices**: https://grafana.com/docs/loki/latest/best-practices/

## ✅ Verification Checklist

- [ ] Loki service running (`docker-compose ps`)
- [ ] Promtail service running
- [ ] Loki health check OK (`curl localhost:3100/ready`)
- [ ] Promtail targets discovered (`curl localhost:9080/targets`)
- [ ] Logs flowing to Loki (check Grafana Explore)
- [ ] JSON parsing working (labels visible)
- [ ] Trace correlation configured (derived fields)
- [ ] Dashboards created
- [ ] Alerts configured (optional)

---

**Happy Logging!** 🎉 Bạn giờ đã có complete observability stack với Metrics + Traces + Logs!
