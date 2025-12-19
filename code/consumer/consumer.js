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
    service: 'kafka-consumer',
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
  clientId: 'demo-consumer',
  brokers: ['localhost:9092'], // Kết nối đến Kafka container
});

// Tên topic (phải khớp với producer)
const TOPIC_NAME = 'demo-messages';
const CONSUMER_GROUP = 'demo-consumer-group';

// Tạo consumer
const consumer = kafka.consumer({ groupId: CONSUMER_GROUP });

// Prometheus metrics
const kafkaConsumerMessagesTotal = new promClient.Counter({
  name: 'kafka_consumer_messages_total',
  help: 'Total number of messages consumed from Kafka',
  labelNames: ['topic', 'message_type', 'status']
});

const kafkaConsumerProcessingLatency = new promClient.Histogram({
  name: 'kafka_consumer_processing_duration_seconds',
  help: 'Time spent processing messages',
  labelNames: ['topic', 'message_type'],
  buckets: [0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5]
});

const kafkaConsumerLag = new promClient.Gauge({
  name: 'kafka_consumer_lag',
  help: 'Consumer lag (messages pending)',
  labelNames: ['topic', 'partition']
});

const kafkaConsumerConnectionStatus = new promClient.Gauge({
  name: 'kafka_consumer_connection_status',
  help: 'Kafka consumer connection status (1=connected, 0=disconnected)'
});

// OpenTelemetry metrics
const meter = metrics.getMeter('kafka-consumer');
const consumedMessageCounter = meter.createCounter('kafka.consumer.messages', {
  description: 'Number of messages consumed'
});

const processingLatency = meter.createHistogram('kafka.consumer.duration', {
  description: 'Time to process messages',
  unit: 'ms'
});

// Prometheus metrics endpoint
const express = require('express');
const metricsApp = express();
const port = process.env.CONSUMER_METRICS_PORT || 3002;

metricsApp.get('/metrics', async (req, res) => {
  try {
    res.set('Content-Type', promClient.register.contentType);
    res.end(await promClient.register.metrics());
  } catch (err) {
    res.status(500).end(err);
  }
});

metricsApp.get('/health', (req, res) => {
  res.json({ status: 'healthy', service: 'kafka-consumer', timestamp: new Date().toISOString() });
});

// Start metrics server
if (process.env.ENABLE_METRICS !== 'false') {
  metricsApp.listen(port, () => {
    console.log(`📊 Prometheus metrics available at http://localhost:${port}/metrics`);
    console.log(`🏥 Health check available at http://localhost:${port}/health`);
  });
}

// Hàm xử lý message với telemetry
const processMessage = async (message, topic = null, partition = null) => {
  const tracer = trace.getTracer('kafka-consumer');
  const span = tracer.startSpan('consumer.processMessage', {
    attributes: {
      [SemanticAttributes.MESSAGING_SYSTEM]: 'kafka',
      [SemanticAttributes.MESSAGING_DESTINATION]: topic || 'unknown',
      [SemanticAttributes.MESSAGING_MESSAGE_ID]: message.key?.toString() || 'unknown',
      [SemanticAttributes.MESSAGING_KAFKA_PARTITION]: partition,
      [SemanticAttributes.MESSAGING_KAFKA_OFFSET]: message.offset,
    }
  });

  const startTime = Date.now();
  
  try {
    const messageData = JSON.parse(message.value);
    const messageType = messageData.type || 'unknown';
    const headers = message.headers || {};
    
    // Set span attributes
    span.setAttributes({
      'messaging.kafka.message_type': messageType,
      [SemanticAttributes.MESSAGING_MESSAGE_PAYLOAD_SIZE_BYTES]: JSON.stringify(message.value).length,
      'message.id': messageData.id,
    });
    
    console.log('\n📨 Nhận được message mới:');
    console.log('┌─────────────────────────────────────────────────');
    console.log('│ Topic:', topic || 'N/A');
    console.log('│ Partition:', partition || 'N/A');
    console.log('│ Offset:', message.offset);
    console.log('│ Key:', message.key ? message.key.toString() : 'N/A');
    console.log('│ Timestamp:', message.timestamp && !isNaN(message.timestamp) ? new Date(parseInt(message.timestamp)).toISOString() : 'N/A');
    console.log('├─────────────────────────────────────────────────');
    console.log('│ Headers:');
    Object.entries(headers).forEach(([key, value]) => {
      console.log('│  ', key, ':', value.toString());
    });
    console.log('├─────────────────────────────────────────────────');
    console.log('│ Message Data:');
    console.log('│   ID:', messageData.id);
    console.log('│   Type:', messageType);
    console.log('│   Message:', messageData.message);
    console.log('│   Timestamp:', messageData.timestamp);
    console.log('└─────────────────────────────────────────────────\n');
    
    // Xử lý theo type với tracing
    const processingSpan = tracer.startSpan(`consumer.process.${messageType}`);
    
    try {
      switch (messageType) {
        case 'welcome':
          console.log('🎉 Welcome message detected!');
          processingSpan.setAttributes({ 'message.processing.type': 'welcome' });
          break;
        case 'info':
          console.log('ℹ️  Info message received');
          processingSpan.setAttributes({ 'message.processing.type': 'info' });
          break;
        case 'status':
          console.log('📊 Status update received');
          processingSpan.setAttributes({ 'message.processing.type': 'status' });
          break;
        case 'user-input':
          console.log('💬 User input message');
          processingSpan.setAttributes({ 'message.processing.type': 'user-input' });
          break;
        case 'stream':
          console.log('🌊 Streaming message #', messageData.counter);
          processingSpan.setAttributes({ 
            'message.processing.type': 'stream',
            'message.stream.counter': messageData.counter 
          });
          break;
        default:
          console.log('❓ Unknown message type:', messageType);
          processingSpan.setAttributes({ 'message.processing.type': 'unknown' });
      }
      
      processingSpan.setStatus({ code: 1 });
    } catch (processingError) {
      processingSpan.recordException(processingError);
      processingSpan.setStatus({ code: 2, message: processingError.message });
    } finally {
      processingSpan.end();
    }

    // Record metrics
    const duration = Date.now() - startTime;
    
    // Prometheus metrics
    kafkaConsumerMessagesTotal.inc({ 
      topic: topic || 'unknown', 
      message_type: messageType, 
      status: 'success' 
    });
    kafkaConsumerProcessingLatency.observe({ 
      topic: topic || 'unknown', 
      message_type: messageType 
    }, duration / 1000);
    
    // OpenTelemetry metrics
    consumedMessageCounter.add(1, { 
      topic: topic || 'unknown', 
      message_type: messageType,
      status: 'success'
    });
    processingLatency.record(duration, { 
      topic: topic || 'unknown', 
      message_type: messageType 
    });

    // Structured log
    logStructured('info', 'Message processed successfully', {
      topic: topic || 'unknown',
      partition: partition,
      offset: message.offset,
      message_type: messageType,
      message_key: message.key?.toString(),
      message_id: messageData.id,
      duration_ms: duration,
      status: 'success',
      payload_size_bytes: JSON.stringify(message.value).length
    });

    span.setStatus({ code: 1 });
    return true;

  } catch (error) {
    const duration = Date.now() - startTime;
    
    // Error metrics
    kafkaConsumerMessagesTotal.inc({ 
      topic: topic || 'unknown', 
      message_type: 'unknown', 
      status: 'error' 
    });
    kafkaConsumerProcessingLatency.observe({ 
      topic: topic || 'unknown', 
      message_type: 'unknown' 
    }, duration / 1000);

    span.recordException(error);
    span.setStatus({ code: 2, message: error.message });
    
    // Structured error log
    logStructured('error', 'Failed to process message', {
      topic: topic || 'unknown',
      partition: partition,
      offset: message.offset,
      message_key: message.key?.toString(),
      duration_ms: duration,
      status: 'error',
      error_message: error.message,
      error_name: error.name,
      error_stack: error.stack,
      raw_message: message.value.toString()
    });
    
    console.error('❌ Lỗi khi xử lý message:', error);
    console.log('Raw message:', message.value.toString());
    return false;
  } finally {
    span.end();
  }
};

// Hàm chạy consumer cơ bản
const runConsumer = async () => {
  try {
    // Kết nối đến Kafka
    await consumer.connect();
    kafkaConsumerConnectionStatus.set(1);
    console.log('✅ Consumer đã kết nối thành công đến Kafka!');
    
    // Subscribe topic
    await consumer.subscribe({ 
      topic: TOPIC_NAME, 
      fromBeginning: false // Chỉ nhận messages mới
    });
    
    console.log(`👂 Đang lắng nghe topic: ${TOPIC_NAME}`);
    console.log('🔍 Consumer Group:', CONSUMER_GROUP);
    console.log('⏳ Chờ messages... (Ctrl+C để dừng)\n');
    
    // Bắt đầu consume
    await consumer.run({
      eachMessage: async ({ topic, partition, message }) => {
        await processMessage(message, topic, partition);
      },
    });
    
  } catch (error) {
    kafkaConsumerConnectionStatus.set(0);
    console.error('❌ Lỗi khi chạy consumer:', error);
    await consumer.disconnect();
  }
};

// Hàm chạy consumer và đọc từ đầu
const runConsumerFromBeginning = async () => {
  try {
    await consumer.connect();
    kafkaConsumerConnectionStatus.set(1);
    console.log('✅ Consumer đã kết nối thành công đến Kafka!');
    
    await consumer.subscribe({ 
      topic: TOPIC_NAME, 
      fromBeginning: true // Đọc tất cả messages từ đầu
    });
    
    console.log(`📚 Đọc tất cả messages từ đầu topic: ${TOPIC_NAME}`);
    console.log('🔍 Consumer Group:', CONSUMER_GROUP);
    console.log('⏳ Đang xử lý...\n');
    
    await consumer.run({
      eachMessage: async ({ topic, partition, message }) => {
        await processMessage(message, topic, partition);
      },
    });
    
  } catch (error) {
    kafkaConsumerConnectionStatus.set(0);
    console.error('❌ Lỗi khi chạy consumer:', error);
    await consumer.disconnect();
  }
};

// Hàm chạy consumer với batch processing
const runBatchConsumer = async () => {
  try {
    await consumer.connect();
    kafkaConsumerConnectionStatus.set(1);
    console.log('✅ Consumer đã kết nối thành công đến Kafka!');
    
    await consumer.subscribe({ 
      topic: TOPIC_NAME, 
      fromBeginning: false 
    });
    
    console.log(`📦 Bắt đầu batch consumer cho topic: ${TOPIC_NAME}`);
    console.log('🔍 Consumer Group:', CONSUMER_GROUP);
    console.log('⏳ Chờ batch messages...\n');
    
    await consumer.run({
      eachBatch: async ({ batch }) => {
        console.log(`📥 Nhận được batch với ${batch.messages.length} messages`);
        
        for (const message of batch.messages) {
          await processMessage(message, batch.topic, batch.partition);
        }
        
        console.log('✅ Đã xử lý xong batch\n');
      },
    });
    
  } catch (error) {
    kafkaConsumerConnectionStatus.set(0);
    console.error('❌ Lỗi khi chạy batch consumer:', error);
    await consumer.disconnect();
  }
};

// Hàm chạy consumer với commit thủ công
const runManualCommitConsumer = async () => {
  try {
    await consumer.connect();
    kafkaConsumerConnectionStatus.set(1);
    console.log('✅ Consumer đã kết nối thành công đến Kafka!');
    
    await consumer.subscribe({ 
      topic: TOPIC_NAME, 
      fromBeginning: false 
    });
    
    console.log(`🎯 Manual commit consumer cho topic: ${TOPIC_NAME}`);
    console.log('🔍 Consumer Group:', CONSUMER_GROUP);
    console.log('⏳ Chờ messages...\n');
    
    await consumer.run({
      eachMessage: async ({ topic, partition, message }) => {
        const success = await processMessage(message, topic, partition);
        
        if (success) {
          // Commit message thành công
          console.log('✅ Message processed and committed');
        } else {
          console.log('⚠️  Message processing failed, skipping commit');
        }
      },
    });
    
  } catch (error) {
    kafkaConsumerConnectionStatus.set(0);
    console.error('❌ Lỗi khi chạy manual commit consumer:', error);
    await consumer.disconnect();
  }
};

// Hàm hiển thị thông tin consumer
const showConsumerInfo = async () => {
  try {
    const admin = kafka.admin();
    await admin.connect();
    
    console.log('📊 Thông tin Kafka Consumer:');
    console.log('┌─────────────────────────────────────');
    console.log('│ Broker:', 'localhost:9092');
    console.log('│ Topic:', TOPIC_NAME);
    console.log('│ Consumer Group:', CONSUMER_GROUP);
    console.log('│ Client ID:', 'demo-consumer');
    console.log('└─────────────────────────────────────');
    
    // Lấy thông tin topic
    const metadata = await admin.fetchTopicMetadata({ topics: [TOPIC_NAME] });
    if (metadata.topics.length > 0) {
      const topicInfo = metadata.topics[0];
      console.log('\n📋 Topic Metadata:');
      console.log('┌─────────────────────────────────────');
      console.log('│ Name:', topicInfo.name);
      console.log('│ Partitions:', topicInfo.partitions.length);
      topicInfo.partitions.forEach((partition, index) => {
        console.log(`│   Partition ${index}: Leader ${partition.leader}`);
      });
      console.log('└─────────────────────────────────────');
    }
    
    await admin.disconnect();
  } catch (error) {
    console.error('❌ Lỗi khi lấy thông tin consumer:', error);
  }
};

// Xử lý command line arguments
const args = process.argv.slice(2);

if (args[0] === 'from-beginning') {
  showConsumerInfo();
  runConsumerFromBeginning();
} else if (args[0] === 'batch') {
  showConsumerInfo();
  runBatchConsumer();
} else if (args[0] === 'manual') {
  showConsumerInfo();
  runManualCommitConsumer();
} else if (args[0] === 'info') {
  showConsumerInfo();
} else {
  // Mặc định: chạy consumer cơ bản
  showConsumerInfo();
  runConsumer();
}

// Xử lý graceful shutdown
process.on('SIGINT', async () => {
  console.log('\n⏹️ Đang dừng consumer...');
  try {
    kafkaConsumerConnectionStatus.set(0);
    await consumer.disconnect();
    console.log('✅ Consumer đã dừng thành công');
    process.exit(0);
  } catch (error) {
    console.error('❌ Lỗi khi dừng consumer:', error);
    process.exit(1);
  }
});

module.exports = {
  runConsumer,
  runConsumerFromBeginning,
  runBatchConsumer,
  runManualCommitConsumer,
  showConsumerInfo,
  consumer,
  kafka
};
