const { NodeSDK } = require('@opentelemetry/sdk-node');
const { resourceFromAttributes } = require('@opentelemetry/resources');
const { SemanticResourceAttributes } = require('@opentelemetry/semantic-conventions');
const { OTLPTraceExporter } = require('@opentelemetry/exporter-trace-otlp-grpc');
const { getNodeAutoInstrumentations } = require('@opentelemetry/auto-instrumentations-node');

// Initialize OpenTelemetry SDK
const sdk = new NodeSDK({
  resource: resourceFromAttributes({
    [SemanticResourceAttributes.SERVICE_NAME]: process.env.SERVICE_NAME || 'kafka-demo',
    [SemanticResourceAttributes.SERVICE_VERSION]: process.env.SERVICE_VERSION || '1.0.0',
    [SemanticResourceAttributes.DEPLOYMENT_ENVIRONMENT]: process.env.ENVIRONMENT || 'development',
  }),
  traceExporter: new OTLPTraceExporter({
    url: process.env.TEMPO_ENDPOINT || 'http://localhost:4317',
  }),
  instrumentations: [
    getNodeAutoInstrumentations(),
  ],
});

sdk.start();

console.log('🔍 OpenTelemetry initialized successfully');
console.log(`📊 Service: ${process.env.SERVICE_NAME || 'kafka-demo'}`);
console.log(`🌐 Environment: ${process.env.ENVIRONMENT || 'development'}`);
console.log(`📡 Exporter: ${process.env.TEMPO_ENDPOINT || 'http://localhost:4317'}`);

module.exports = { sdk };
