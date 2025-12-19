// Initialize OpenTelemetry first
require('./telemetry');

const { Kafka } = require('kafkajs');
const { trace } = require('@opentelemetry/api');
const { metrics } = require('@opentelemetry/api');
const { SemanticAttributes } = require('@opentelemetry/semantic-conventions');
const promClient = require('prom-client');

// Structured logging helper
const logStructured = (level, message, additionalData = {}) => {
  const activeSpan = trace.getActiveSpan();
  const spanContext = activeSpan ? activeSpan.spanContext() : null;
  
  const logEntry = {
    timestamp: new Date().toISOString(),
    level: level.toUpperCase(),
    service: 'kafka-producer',
    message: message,
    ...additionalData
  };
  
  // Add trace context if available
  if (spanContext && spanContext.traceId) {
    logEntry.trace_id = spanContext.traceId;
    logEntry.span_id = spanContext.spanId;
  }
  
  console.log(JSON.stringify(logEntry));
};

// Cấu hình Kafka
const kafka = new Kafka({
  clientId: 'demo-producer',
  brokers: ['localhost:9092'], // Kết nối đến Kafka container
  connectionTimeout: 10000,
  requestTimeout: 30000,
  retry: {
    retries: 8,
    initialRetryTime: 300,
    maxRetryTime: 30000
  }
});

// Tạo producer
const producer = kafka.producer();

// Tên topic
const TOPIC_NAME = 'demo-messages';

// Prometheus metrics
const kafkaProducerMessagesTotal = new promClient.Counter({
  name: 'kafka_producer_messages_total',
  help: 'Total number of messages sent to Kafka',
  labelNames: ['topic', 'message_type', 'status']
});

const kafkaProducerLatency = new promClient.Histogram({
  name: 'kafka_producer_send_duration_seconds',
  help: 'Time spent sending messages to Kafka',
  labelNames: ['topic', 'message_type'],
  buckets: [0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5]
});

const kafkaProducerConnectionStatus = new promClient.Gauge({
  name: 'kafka_producer_connection_status',
  help: 'Kafka producer connection status (1=connected, 0=disconnected)'
});

// OpenTelemetry metrics
const meter = metrics.getMeter('kafka-producer');
const messageCounter = meter.createCounter('kafka.producer.messages', {
  description: 'Number of messages sent'
});

const messageLatency = meter.createHistogram('kafka.producer.duration', {
  description: 'Time to send messages',
  unit: 'ms'
});

// Prometheus metrics endpoint
const express = require('express');
const metricsApp = express();
const port = process.env.PRODUCER_METRICS_PORT || 3001;

metricsApp.get('/metrics', async (req, res) => {
  try {
    res.set('Content-Type', promClient.register.contentType);
    res.end(await promClient.register.metrics());
  } catch (err) {
    res.status(500).end(err);
  }
});

metricsApp.get('/health', (req, res) => {
  res.json({ status: 'healthy', service: 'kafka-producer', timestamp: new Date().toISOString() });
});

// Start metrics server
if (process.env.ENABLE_METRICS !== 'false') {
  metricsApp.listen(port, () => {
    console.log(`📊 Prometheus metrics available at http://localhost:${port}/metrics`);
    console.log(`🏥 Health check available at http://localhost:${port}/health`);
  });
}

// Helper function to send messages with telemetry
const sendMessageWithTelemetry = async (message, messageType = 'unknown') => {
  const tracer = trace.getTracer('kafka-producer');
  const span = tracer.startSpan(`kafka.producer.send.${messageType}`, {
    attributes: {
      [SemanticAttributes.MESSAGING_SYSTEM]: 'kafka',
      [SemanticAttributes.MESSAGING_DESTINATION]: TOPIC_NAME,
      [SemanticAttributes.MESSAGING_MESSAGE_ID]: message.key,
      'messaging.kafka.message_type': messageType,
    }
  });

  const startTime = Date.now();
  
  try {
    const result = await producer.send({
      topic: TOPIC_NAME,
      messages: [message],
    });

    const duration = (Date.now() - startTime) / 1000;
    
    // Prometheus metrics
    kafkaProducerMessagesTotal.inc({ 
      topic: TOPIC_NAME, 
      message_type: messageType, 
      status: 'success' 
    });
    kafkaProducerLatency.observe({ topic: TOPIC_NAME, message_type: messageType }, duration);
    
    // OpenTelemetry metrics
    messageCounter.add(1, { 
      topic: TOPIC_NAME, 
      message_type: messageType,
      status: 'success'
    });
    messageLatency.record(duration * 1000, { topic: TOPIC_NAME, message_type: messageType });

    span.setAttributes({
      [SemanticAttributes.MESSAGING_OPERATION]: 'send',
      [SemanticAttributes.MESSAGING_MESSAGE_PAYLOAD_SIZE_BYTES]: JSON.stringify(message.value).length,
      'kafka.producer.result.topic_partitions': Object.keys(result).length,
    });

    // Structured log
    logStructured('info', 'Message sent successfully', {
      topic: TOPIC_NAME,
      message_type: messageType,
      message_key: message.key,
      duration_ms: duration * 1000,
      status: 'success',
      payload_size_bytes: JSON.stringify(message.value).length
    });

    console.log(`📤 Đã gửi ${messageType} message thành công!`);
    return result;

  } catch (error) {
    const duration = (Date.now() - startTime) / 1000;
    
    // Error metrics
    kafkaProducerMessagesTotal.inc({ 
      topic: TOPIC_NAME, 
      message_type: messageType, 
      status: 'error' 
    });
    kafkaProducerLatency.observe({ topic: TOPIC_NAME, message_type: messageType }, duration);

    span.recordException(error);
    span.setStatus({ code: 2, message: error.message });
    
    // Structured error log
    logStructured('error', 'Failed to send message', {
      topic: TOPIC_NAME,
      message_type: messageType,
      message_key: message.key,
      duration_ms: duration * 1000,
      status: 'error',
      error_message: error.message,
      error_name: error.name,
      error_stack: error.stack
    });
    
    console.error(`❌ Lỗi khi gửi ${messageType} message:`, error);
    throw error;
  } finally {
    span.end();
  }
};

// Hàm chạy producer
const runProducer = async () => {
  const tracer = trace.getTracer('kafka-producer');
  const span = tracer.startSpan('producer.runProducer');

  try {
    console.log('🔌 Đang kết nối tới Kafka...');
    await producer.connect();
    kafkaProducerConnectionStatus.set(1);
    console.log('✅ Đã kết nối tới Kafka thành công!');
    
    console.log('🚀 Bắt đầu gửi demo messages...');
    
    // Gửi message demo với telemetry
    const messages = [
      {
        key: 'message-1',
        value: JSON.stringify({
          id: 1,
          message: 'Chào mừng bạn đến với Kafka Demo!',
          timestamp: new Date().toISOString(),
          type: 'welcome'
        }),
        headers: {
          'source': 'demo-producer',
          'version': '1.0'
        }
      },
      {
        key: 'message-2',
        value: JSON.stringify({
          id: 2,
          message: 'Đây là message thứ hai',
          timestamp: new Date().toISOString(),
          type: 'info'
        }),
        headers: {
          'source': 'demo-producer',
          'version': '1.0'
        }
      },
      {
        key: 'message-3',
        value: JSON.stringify({
          id: 3,
          message: 'Producer đang hoạt động tốt với đầy đủ OpenTelemetry!',
          timestamp: new Date().toISOString(),
          type: 'status'
        }),
        headers: {
          'source': 'demo-producer',
          'version': '1.0'
        }
      }
    ];

    // Gửi từng message với telemetry
    for (const message of messages) {
      const messageData = JSON.parse(message.value);
      await sendMessageWithTelemetry(message, messageData.type);
    }

    console.log(`✅ Đã gửi ${messages.length} demo messages thành công!`);
    console.log('Topic:', TOPIC_NAME);

  } catch (error) {
    span.recordException(error);
    console.error('❌ Lỗi trong runProducer:', error);
  } finally {
    span.end();
    kafkaProducerConnectionStatus.set(0);
    await producer.disconnect();
    console.log('🔌 Producer đã ngắt kết nối');
  }
};

// Hàm gửi message đơn lẻ (tương tác)
const sendSingleMessage = async (messageContent) => {
  const tracer = trace.getTracer('kafka-producer');
  const span = tracer.startSpan('producer.sendSingleMessage');

  try {
    console.log('🔌 Đang kết nối tới Kafka...');
    await producer.connect();
    kafkaProducerConnectionStatus.set(1);
    console.log('✅ Đã kết nối tới Kafka thành công!');
    
    const message = {
      key: `message-${Date.now()}`,
      value: JSON.stringify({
        id: Date.now(),
        message: messageContent,
        timestamp: new Date().toISOString(),
        type: 'user-input'
      }),
      headers: {
        'source': 'demo-producer',
        'version': '1.0'
      }
    };

    const result = await sendMessageWithTelemetry(message, 'user-input');
    
    console.log('✅ Đã gửi message:', messageContent);
    return result;

  } catch (error) {
    span.recordException(error);
    console.error('❌ Lỗi khi gửi message:', error);
    throw error;
  } finally {
    span.end();
    kafkaProducerConnectionStatus.set(0);
    await producer.disconnect();
    console.log('🔌 Producer đã ngắt kết nối');
  }
};

// Hàm gửi messages liên tục (streaming)
const startStreaming = async (intervalMs = 2000) => {
  const tracer = trace.getTracer('kafka-producer');
  const span = tracer.startSpan('producer.startStreaming', {
    attributes: {
      'streaming.interval_ms': intervalMs
    }
  });

  try {
    console.log('🔌 Đang kết nối tới Kafka...');
    await producer.connect();
    kafkaProducerConnectionStatus.set(1);
    console.log('✅ Đã kết nối tới Kafka thành công!');
    
    console.log(`🚀 Bắt đầu streaming messages mỗi ${intervalMs}ms...`);
    
    let counter = 1;
    let successCount = 0;
    let errorCount = 0;
    
    const interval = setInterval(async () => {
      try {
        const message = {
          key: `stream-message-${counter}`,
          value: JSON.stringify({
            id: counter,
            message: `Streaming message số ${counter}`,
            timestamp: new Date().toISOString(),
            type: 'stream',
            counter: counter
          }),
          headers: {
            'source': 'demo-producer',
            'version': '1.0',
            'stream-id': 'demo-stream'
          }
        };

        await sendMessageWithTelemetry(message, 'stream');
        successCount++;
        counter++;

      } catch (error) {
        errorCount++;
        console.error(`❌ Lỗi khi gửi streaming message #${counter}:`, error);
      }
    }, intervalMs);

    // Dừng sau 30 giây hoặc khi người dùng nhấn Ctrl+C
    setTimeout(() => {
      clearInterval(interval);
      
      span.setAttributes({
        'streaming.total_messages': counter - 1,
        'streaming.success_count': successCount,
        'streaming.error_count': errorCount
      });
      
      console.log(`⏹️ Dừng streaming... Total: ${successCount} success, ${errorCount} errors`);
      span.end();
      producer.disconnect();
    }, 30000);

    // Xử lý Ctrl+C
    process.on('SIGINT', () => {
      clearInterval(interval);
      
      span.setAttributes({
        'streaming.total_messages': counter - 1,
        'streaming.success_count': successCount,
        'streaming.error_count': errorCount,
        'streaming.terminated_by': 'user'
      });
      
      console.log(`\n⏹️ Dừng streaming do người dùng yêu cầu... Total: ${successCount} success, ${errorCount} errors`);
      span.end();
      producer.disconnect();
      process.exit(0);
    });

  } catch (error) {
    span.recordException(error);
    console.error('❌ Lỗi khi bắt đầu streaming:', error);
    span.end();
  }
};

// Xử lý command line arguments
const args = process.argv.slice(2);

if (args[0] === 'stream') {
  const interval = args[1] ? parseInt(args[1]) : 2000;
  startStreaming(interval);
} else if (args[0] === 'single' && args[1]) {
  sendSingleMessage(args[1]);
} else {
  // Mặc định: chạy demo basic
  runProducer();
}

module.exports = {
  runProducer,
  sendSingleMessage,
  startStreaming,
  producer,
  kafka
};
