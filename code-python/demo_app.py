"""
OpenTelemetry Demo Application - Python
Gửi Traces, Logs và Metrics đến OTel Collector
"""

import logging
import time
import random
from opentelemetry import trace, metrics
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import BatchSpanProcessor
from opentelemetry.sdk.metrics import MeterProvider
from opentelemetry.sdk.metrics.export import PeriodicExportingMetricReader
from opentelemetry.sdk.resources import Resource
from opentelemetry.exporter.otlp.proto.grpc.trace_exporter import OTLPSpanExporter
from opentelemetry.exporter.otlp.proto.grpc.metric_exporter import OTLPMetricExporter
from opentelemetry.semconv.resource import ResourceAttributes
from opentelemetry._logs import set_logger_provider
from opentelemetry.sdk._logs import LoggerProvider, LoggingHandler
from opentelemetry.sdk._logs.export import BatchLogRecordProcessor
from opentelemetry.exporter.otlp.proto.grpc._log_exporter import OTLPLogExporter

# ==========================
# CONFIGURATION
# ==========================

SERVICE_NAME = "python-demo-app"
OTEL_COLLECTOR_ENDPOINT = "localhost:4317"

# ==========================
# SETUP RESOURCE
# ==========================

resource = Resource.create({
    ResourceAttributes.SERVICE_NAME: SERVICE_NAME,
    ResourceAttributes.SERVICE_VERSION: "1.0.0",
    ResourceAttributes.DEPLOYMENT_ENVIRONMENT: "development",
})

# ==========================
# SETUP TRACING
# ==========================

trace_provider = TracerProvider(resource=resource)
otlp_trace_exporter = OTLPSpanExporter(
    endpoint=OTEL_COLLECTOR_ENDPOINT,
    insecure=True,
)
trace_provider.add_span_processor(BatchSpanProcessor(otlp_trace_exporter))
trace.set_tracer_provider(trace_provider)

tracer = trace.get_tracer(__name__)

print(f"✅ Tracing initialized: {SERVICE_NAME}")

# ==========================
# SETUP METRICS
# ==========================

metric_reader = PeriodicExportingMetricReader(
    OTLPMetricExporter(
        endpoint=OTEL_COLLECTOR_ENDPOINT,
        insecure=True,
    ),
    export_interval_millis=5000,  # Export mỗi 5 giây
)

meter_provider = MeterProvider(
    resource=resource,
    metric_readers=[metric_reader],
)
metrics.set_meter_provider(meter_provider)

meter = metrics.get_meter(__name__)

# Tạo các metrics
request_counter = meter.create_counter(
    name="demo.requests.total",
    description="Total number of requests",
    unit="1",
)

request_duration = meter.create_histogram(
    name="demo.request.duration",
    description="Request duration in milliseconds",
    unit="ms",
)

active_users = meter.create_up_down_counter(
    name="demo.active_users",
    description="Number of active users",
    unit="1",
)

cpu_usage = meter.create_observable_gauge(
    name="demo.cpu.usage",
    description="Current CPU usage percentage",
    unit="%",
    callbacks=[lambda options: [metrics.Observation(random.uniform(20, 80))]],
)

print(f"✅ Metrics initialized: {SERVICE_NAME}")

# ==========================
# SETUP LOGGING
# ==========================

# Setup Logger Provider
logger_provider = LoggerProvider(resource=resource)
set_logger_provider(logger_provider)

# Add OTLP Log Exporter
otlp_log_exporter = OTLPLogExporter(
    endpoint=OTEL_COLLECTOR_ENDPOINT,
    insecure=True,
)
logger_provider.add_log_record_processor(BatchLogRecordProcessor(otlp_log_exporter))

# Attach OTEL handler to Python logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)
handler = LoggingHandler(level=logging.NOTSET, logger_provider=logger_provider)
logger.addHandler(handler)

print(f"✅ Logging initialized: {SERVICE_NAME}")

# ==========================
# DEMO FUNCTIONS
# ==========================

def simulate_request(request_type: str):
    """Giả lập một HTTP request với tracing và metrics"""
    
    with tracer.start_as_current_span(f"process_{request_type}_request") as span:
        # Add span attributes
        span.set_attribute("http.method", "GET")
        span.set_attribute("http.route", f"/{request_type}")
        span.set_attribute("request.type", request_type)
        
        # Simulate processing time
        processing_time = random.randint(50, 500)
        time.sleep(processing_time / 1000.0)
        
        # Record metrics
        request_counter.add(1, {"request_type": request_type, "status": "success"})
        request_duration.record(processing_time, {"request_type": request_type})
        
        # Log the request
        logger.info(
            f"Processed {request_type} request",
            extra={
                "request_type": request_type,
                "processing_time_ms": processing_time,
                "status": "success"
            }
        )
        
        span.set_attribute("processing_time_ms", processing_time)
        
        return processing_time


def simulate_error():
    """Giả lập một lỗi với tracing"""
    
    with tracer.start_as_current_span("error_operation") as span:
        try:
            # Simulate an error
            span.set_attribute("operation", "risky_operation")
            logger.warning("About to perform risky operation")
            
            # Random error
            if random.random() < 0.5:
                raise ValueError("Simulated error occurred!")
            
            logger.info("Risky operation succeeded")
            request_counter.add(1, {"request_type": "risky", "status": "success"})
            
        except Exception as e:
            # Record exception in span
            span.record_exception(e)
            span.set_status(trace.Status(trace.StatusCode.ERROR, str(e)))
            
            # Log error
            logger.error(
                f"Error in operation: {str(e)}",
                extra={"error_type": type(e).__name__},
                exc_info=True
            )
            
            # Record error metric
            request_counter.add(1, {"request_type": "risky", "status": "error"})


def simulate_nested_spans():
    """Giả lập nested spans (parent-child relationship)"""
    
    with tracer.start_as_current_span("parent_operation") as parent_span:
        parent_span.set_attribute("operation_type", "complex")
        logger.info("Starting complex operation with nested spans")
        
        # Child span 1
        with tracer.start_as_current_span("database_query") as db_span:
            db_span.set_attribute("db.system", "postgresql")
            db_span.set_attribute("db.statement", "SELECT * FROM users")
            time.sleep(random.randint(20, 100) / 1000.0)
            logger.info("Database query completed")
        
        # Child span 2
        with tracer.start_as_current_span("cache_lookup") as cache_span:
            cache_span.set_attribute("cache.system", "redis")
            cache_span.set_attribute("cache.key", "user:123")
            time.sleep(random.randint(10, 50) / 1000.0)
            logger.info("Cache lookup completed")
        
        # Child span 3
        with tracer.start_as_current_span("external_api_call") as api_span:
            api_span.set_attribute("http.url", "https://api.example.com/data")
            api_span.set_attribute("http.method", "GET")
            time.sleep(random.randint(50, 200) / 1000.0)
            logger.info("External API call completed")
        
        parent_span.set_attribute("total_operations", 3)
        logger.info("Complex operation completed successfully")


def simulate_user_activity():
    """Giả lập user activity với metrics"""
    
    # Simulate users joining
    users_joined = random.randint(1, 5)
    active_users.add(users_joined)
    logger.info(f"{users_joined} users joined", extra={"event": "user_joined", "count": users_joined})
    
    time.sleep(1)
    
    # Simulate users leaving
    users_left = random.randint(1, 3)
    active_users.add(-users_left)
    logger.info(f"{users_left} users left", extra={"event": "user_left", "count": users_left})


# ==========================
# MAIN DEMO LOOP
# ==========================

def run_demo():
    """Chạy demo application"""
    
    print("\n" + "="*60)
    print("🚀 OpenTelemetry Python Demo Application")
    print("="*60)
    print(f"📊 Service: {SERVICE_NAME}")
    print(f"🌐 OTel Collector: {OTEL_COLLECTOR_ENDPOINT}")
    print(f"📡 Sending: Traces ✅ | Logs ✅ | Metrics ✅")
    print("="*60 + "\n")
    
    logger.info("Demo application started", extra={"event": "app_start"})
    
    try:
        iteration = 0
        while True:
            iteration += 1
            print(f"\n--- Iteration {iteration} ---")
            
            # 1. Simulate different types of requests
            request_types = ["api", "web", "mobile", "webhook"]
            selected_type = random.choice(request_types)
            duration = simulate_request(selected_type)
            print(f"✅ Processed {selected_type} request ({duration}ms)")
            
            time.sleep(0.5)
            
            # 2. Simulate error occasionally
            if random.random() < 0.3:
                try:
                    simulate_error()
                    print("✅ Risky operation succeeded")
                except:
                    print("❌ Error occurred (check logs)")
            
            time.sleep(0.5)
            
            # 3. Simulate nested operations
            if random.random() < 0.4:
                simulate_nested_spans()
                print("✅ Complex nested operation completed")
            
            time.sleep(0.5)
            
            # 4. Simulate user activity
            simulate_user_activity()
            print("✅ User activity simulated")
            
            # Wait before next iteration
            wait_time = random.randint(2, 5)
            print(f"⏳ Waiting {wait_time}s before next iteration...")
            time.sleep(wait_time)
            
    except KeyboardInterrupt:
        print("\n\n⏹️ Stopping demo application...")
        logger.info("Demo application stopped", extra={"event": "app_stop"})
        print("✅ Demo completed. Check Grafana for traces, logs, and metrics!")
        print(f"   - Grafana: http://localhost:3000")
        print(f"   - Traces: Tempo datasource")
        print(f"   - Logs: Loki datasource (service_name=\"{SERVICE_NAME}\")")
        print(f"   - Metrics: Prometheus datasource")


if __name__ == "__main__":
    run_demo()
