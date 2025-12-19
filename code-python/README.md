# 🐍 OpenTelemetry Python Demo Application

Demo application bằng Python để minh họa cách gửi **Traces**, **Logs**, và **Metrics** đến **OTel Collector**, sau đó được forward đến **Tempo** (traces), **Loki** (logs), và **Prometheus** (metrics).

## 📋 Tổng Quan

Application này giả lập các hoạt động thực tế bao gồm:
- ✅ **HTTP Requests** với different types (api, web, mobile, webhook)
- ✅ **Error Handling** với exception tracking
- ✅ **Nested Spans** (parent-child relationships)
- ✅ **User Activity Tracking** với metrics
- ✅ **Structured Logging** với context

## 🏗️ Kiến Trúc

```
Python App
    ↓
  OTel SDK
    ↓
OTLP Exporter (gRPC :4317)
    ↓
OTel Collector
    ├─→ Tempo (Traces)
    ├─→ Loki (Logs)
    └─→ Prometheus (Metrics)
         ↓
      Grafana (Visualization)
```

## 📦 Dependencies

- **opentelemetry-api**: Core OpenTelemetry API
- **opentelemetry-sdk**: SDK implementation
- **opentelemetry-exporter-otlp-proto-grpc**: OTLP gRPC exporter
- **opentelemetry-instrumentation**: Base instrumentation
- **opentelemetry-instrumentation-logging**: Logging instrumentation

## 🚀 Quick Start

### 1. Kích Hoạt Virtual Environment

```bash
# Windows (Git Bash)
source env/Scripts/activate

# Windows (CMD)
env\Scripts\activate.bat

# Linux/Mac
source env/bin/activate
```

### 2. Cài Đặt Dependencies (nếu chưa)

```bash
pip install -r requirements.txt
```

### 3. Đảm Bảo OTel Collector Đang Chạy

```bash
# Từ root directory
docker-compose up -d otel-collector tempo loki prometheus grafana
```

Verify:
```bash
# OTel Collector health check
curl http://localhost:13133/health

# Grafana
curl http://localhost:3000
```

### 4. Chạy Demo Application

```bash
python demo_app.py
```

## 📊 Output Mẫu

```
============================================================
🚀 OpenTelemetry Python Demo Application
============================================================
📊 Service: python-demo-app
🌐 OTel Collector: localhost:4317
📡 Sending: Traces ✅ | Logs ✅ | Metrics ✅
============================================================

✅ Tracing initialized: python-demo-app
✅ Metrics initialized: python-demo-app
✅ Logging initialized: python-demo-app

--- Iteration 1 ---
✅ Processed api request (234ms)
✅ Risky operation succeeded
✅ Complex nested operation completed
✅ User activity simulated
⏳ Waiting 3s before next iteration...
```

## 🔍 Features Demo

### 1. **Traces (Tempo)**

Application tạo các spans với:
- **Basic Spans**: Simple request processing
- **Nested Spans**: Parent-child relationships (database → cache → API)
- **Span Attributes**: http.method, http.route, processing_time_ms
- **Error Tracking**: Exception recording với stack traces

**Span Examples:**
```python
# Simple span
with tracer.start_as_current_span("process_api_request") as span:
    span.set_attribute("http.method", "GET")
    span.set_attribute("http.route", "/api")

# Nested spans
with tracer.start_as_current_span("parent_operation"):
    with tracer.start_as_current_span("database_query"):
        # DB operation
    with tracer.start_as_current_span("cache_lookup"):
        # Cache operation
```

### 2. **Logs (Loki)**

Structured logging với OpenTelemetry context:
- **Log Levels**: INFO, WARNING, ERROR
- **Extra Fields**: request_type, processing_time_ms, status
- **Trace Context**: Automatic trace_id và span_id injection
- **Exception Logging**: Full stack traces

**Log Examples:**
```python
logger.info(
    "Processed api request",
    extra={
        "request_type": "api",
        "processing_time_ms": 234,
        "status": "success"
    }
)
```

### 3. **Metrics (Prometheus)**

Các loại metrics:
- **Counter**: `demo.requests.total` - Total requests by type and status
- **Histogram**: `demo.request.duration` - Request latency distribution
- **UpDownCounter**: `demo.active_users` - Current active users
- **Gauge**: `demo.cpu.usage` - Observable CPU usage

**Metrics Examples:**
```python
# Counter
request_counter.add(1, {"request_type": "api", "status": "success"})

# Histogram
request_duration.record(234, {"request_type": "api"})

# UpDownCounter
active_users.add(5)  # +5 users
active_users.add(-2)  # -2 users
```

## 📈 Xem Dữ Liệu Trong Grafana

### 1. Truy Cập Grafana
```
http://localhost:3000
```

### 2. Explore Traces (Tempo)

1. Vào **Explore** → Select **Tempo** datasource
2. Search by:
   - **Service Name**: `python-demo-app`
   - **Span Name**: `process_api_request`, `parent_operation`
   - **Tags**: `http.method=GET`, `request.type=api`

**Sample TraceQL Query:**
```traceql
{service.name="python-demo-app"} | select(span.http.route)
```

### 3. Explore Logs (Loki)

1. Vào **Explore** → Select **Loki** datasource
2. LogQL queries:

```logql
# All logs from Python app
{service_name="python-demo-app"}

# Error logs only
{service_name="python-demo-app"} |= "ERROR"

# Specific request type
{service_name="python-demo-app"} | json | request_type="api"

# With processing time filter
{service_name="python-demo-app"} | json | processing_time_ms > 200
```

### 4. Explore Metrics (Prometheus)

1. Vào **Explore** → Select **Prometheus** datasource
2. PromQL queries:

```promql
# Request rate by type
rate(demo_requests_total[1m])

# Request rate by status
sum by (status) (rate(demo_requests_total[1m]))

# Average request duration
rate(demo_request_duration_sum[1m]) / rate(demo_request_duration_count[1m])

# P95 latency
histogram_quantile(0.95, rate(demo_request_duration_bucket[1m]))

# Active users
demo_active_users

# CPU usage
demo_cpu_usage
```

## 🎨 Tạo Dashboard

### Sample Dashboard Panels

**1. Request Rate Panel**
```promql
sum by (request_type) (rate(demo_requests_total{status="success"}[1m]))
```

**2. Error Rate Panel**
```promql
sum(rate(demo_requests_total{status="error"}[1m]))
```

**3. Latency Heatmap**
```promql
sum by (le) (rate(demo_request_duration_bucket[1m]))
```

**4. Active Users Gauge**
```promql
demo_active_users
```

## 🔧 Configuration

### Thay Đổi OTel Collector Endpoint

Edit `demo_app.py`:
```python
OTEL_COLLECTOR_ENDPOINT = "your-collector:4317"
```

### Thay Đổi Service Name

```python
SERVICE_NAME = "your-service-name"
```

### Thay Đổi Export Interval (Metrics)

```python
metric_reader = PeriodicExportingMetricReader(
    OTLPMetricExporter(...),
    export_interval_millis=10000,  # 10 seconds
)
```

## 🐛 Troubleshooting

### Lỗi: Cannot connect to OTel Collector

```bash
# Check OTel Collector is running
docker ps | grep otel-collector

# Check health
curl http://localhost:13133/health

# Check logs
docker logs otel-collector
```

### Không thấy traces trong Tempo

```bash
# Check Tempo is receiving data
curl http://localhost:3200/ready

# Check OTel Collector logs
docker logs otel-collector | grep tempo
```

### Không thấy logs trong Loki

```bash
# Check Loki is running
curl http://localhost:3100/ready

# Check OTel Collector → Loki pipeline
docker logs otel-collector | grep loki
```

### Không thấy metrics trong Prometheus

```bash
# Check Prometheus targets
curl http://localhost:9090/api/v1/targets

# Verify OTel Collector metrics endpoint
curl http://localhost:8888/metrics
```

## 📚 Tài Liệu Tham Khảo

- [OpenTelemetry Python Docs](https://opentelemetry.io/docs/languages/python/)
- [OTLP Specification](https://opentelemetry.io/docs/specs/otlp/)
- [Python SDK API Reference](https://opentelemetry-python.readthedocs.io/)
- [Semantic Conventions](https://opentelemetry.io/docs/specs/semconv/)

## 💡 Tips

1. **Structured Logging**: Luôn dùng `extra={}` để add context vào logs
2. **Span Attributes**: Add meaningful attributes để dễ search và filter
3. **Error Recording**: Dùng `span.record_exception()` để capture full stack traces
4. **Metrics Labels**: Giữ cardinality thấp (tránh user_id, request_id)
5. **Sampling**: Consider sampling cho production để giảm data volume

## 🎯 Next Steps

- [ ] Thêm HTTP server instrumentation (Flask/FastAPI)
- [ ] Thêm database instrumentation
- [ ] Thêm custom context propagation
- [ ] Implement sampling strategies
- [ ] Add performance benchmarks

---

**Tác Giả**: Kafka R1 Demo Project  
**Version**: 1.0.0  
**Last Updated**: 2025-12-18
