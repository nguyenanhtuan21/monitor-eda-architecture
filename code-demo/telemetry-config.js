// File cấu hình telemetry cho Kafka Producer/Consumer
// Sử dụng file này để cấu hình các tham số telemetry

const telemetryConfig = {
  // OpenTelemetry Configuration
  serviceName: process.env.SERVICE_NAME || 'kafka-demo',
  serviceVersion: process.env.SERVICE_VERSION || '1.0.0',
  environment: process.env.ENVIRONMENT || 'development',
  
  // Tempo Configuration
  tempoEndpoint: process.env.TEMPO_ENDPOINT || 'http://localhost:4317',
  
  // Prometheus Configuration
  prometheusEnabled: process.env.ENABLE_METRICS !== 'false',
  producerMetricsPort: process.env.PRODUCER_METRICS_PORT || 3001,
  consumerMetricsPort: process.env.CONSUMER_METRICS_PORT || 3002,
  
  // Resource Attributes
  resourceAttributes: {
    'service.name': process.env.SERVICE_NAME || 'kafka-demo',
    'service.version': process.env.SERVICE_VERSION || '1.0.0',
    'deployment.environment': process.env.ENVIRONMENT || 'development',
    'host.hostname': require('os').hostname(),
  },
  
  // Sampling Configuration
  sampling: {
    type: process.env.SAMPLING_TYPE || 'traceidratio', // 'always_on', 'always_off', 'traceidratio', 'parentbased_always_on'
    ratio: parseFloat(process.env.SAMPLING_RATIO) || 1.0,
  },
  
  // Instrumentation Configuration
  instrumentations: {
    http: { enabled: true },
    https: { enabled: true },
    fs: { enabled: false }, // Disable for performance
    net: { enabled: false }, // Disable for performance
  }
};

module.exports = telemetryConfig;
