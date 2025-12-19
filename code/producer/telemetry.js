const { NodeSDK } = require('@opentelemetry/sdk-node');
const { Resource, resourceFromAttributes } = require('@opentelemetry/resources');
const { SemanticResourceAttributes } = require('@opentelemetry/semantic-conventions');
const { OTLPTraceExporter } = require('@opentelemetry/exporter-trace-otlp-grpc');
const { OTLPLogExporter } = require('@opentelemetry/exporter-logs-otlp-grpc');
const { BatchLogRecordProcessor } = require('@opentelemetry/sdk-logs');
const { getNodeAutoInstrumentations } = require('@opentelemetry/auto-instrumentations-node');
const { logs } = require('@opentelemetry/api-logs');

// Configure resource attributes
const resource = new resourceFromAttributes({
  [SemanticResourceAttributes.SERVICE_NAME]: process.env.SERVICE_NAME || 'kafka-producer',
  [SemanticResourceAttributes.SERVICE_VERSION]: process.env.SERVICE_VERSION || '1.0.0',
  [SemanticResourceAttributes.DEPLOYMENT_ENVIRONMENT]: process.env.ENVIRONMENT || 'development',
});

// Configure OTLP exporters to send to OTel Collector
const otlpEndpoint = process.env.OTEL_COLLECTOR_ENDPOINT || 'localhost:4317';

// Trace exporter
const traceExporter = new OTLPTraceExporter({
  url: `http://${otlpEndpoint}`,
});

// Log exporter
const logExporter = new OTLPLogExporter({
  url: `http://${otlpEndpoint}`,
});

// Initialize OpenTelemetry SDK with logs support
const sdk = new NodeSDK({
  resource: resource,
  traceExporter: traceExporter,
  logRecordProcessor: new BatchLogRecordProcessor(logExporter),
  instrumentations: [
    getNodeAutoInstrumentations({
      // Disable KafkaJS auto-instrumentation to avoid connection issues
      '@opentelemetry/instrumentation-kafkajs': {
        enabled: false,
      },
    }),
  ],
});

sdk.start();

console.log('🔍 OpenTelemetry initialized successfully');
console.log(`📊 Service: ${process.env.SERVICE_NAME || 'kafka-producer'}`);
console.log(`🌐 Environment: ${process.env.ENVIRONMENT || 'development'}`);
console.log(`📡 OTLP Endpoint: ${otlpEndpoint}`);
console.log(`📝 Logs enabled: YES (via OTLP → OTel Collector → Loki)`);

// Export logger for structured logging
const loggerProvider = sdk['_loggerProvider'];
const logger = logs.getLogger('kafka-producer', '1.0.0');

module.exports = { sdk, logger, loggerProvider };
