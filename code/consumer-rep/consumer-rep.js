// Initialize OpenTelemetry first
require('./telemetry');

const { Kafka } = require('kafkajs');
const { trace } = require('@opentelemetry/api');
const { metrics } = require('@opentelemetry/api');
const { SemanticAttributes } = require('@opentelemetry/semantic-conventions');
const promClient = require('prom-client');

// Cấu hình Kafka
const kafka = new Kafka({
  clientId: 'demo-consumer-rep',
  brokers: ['localhost:9092'], // Kết nối đến Kafka container
});

// Tên topic (phải khớp với producer)
const TOPIC_NAME = 'demo-messages';
const CONSUMER_GROUP = 'demo-consumer-rep-group';

// Tạo consumer
const consumer = kafka.consumer({ groupId: CONSUMER_GROUP });

// Prometheus metrics
const kafkaConsumerRepMessagesTotal = new promClient.Counter({
  name: 'kafka_consumer_rep_messages_total',
  help: 'Total number of messages consumed from Kafka by consumer-rep',
  labelNames: ['topic', 'message_type', 'status']
});

const kafkaConsumerRepProcessingLatency = new promClient.Histogram({
  name: 'kafka_consumer_rep_processing_duration_seconds',
  help: 'Time spent processing messages by consumer-rep',
  labelNames: ['topic', 'message_type'],
  buckets: [0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5]
});

const kafkaConsumerRepLag = new promClient.Gauge({
  name: 'kafka_consumer_rep_lag',
  help: 'Consumer Rep lag (messages pending)',
  labelNames: ['topic', 'partition']
});

const kafkaConsumerRepConnectionStatus = new promClient.Gauge({
  name: 'kafka_consumer_rep_connection_status',
  help: 'Kafka Consumer Rep connection status (1=connected, 0=disconnected)'
});

// OpenTelemetry metrics
const meter = metrics.getMeter('kafka-consumer-rep');
const consumedMessageRepCounter = meter.createCounter('kafka.consumer.rep.messages', {
  description: 'Number of messages consumed by consumer-rep'
});

const processingRepLatency = meter.createHistogram('kafka.consumer.rep.duration', {
  description: 'Time to process messages by consumer-rep',
  unit: 'ms'
});

// Prometheus metrics endpoint
const express = require('express');
const metricsApp = express();
const port = process.env.CONSUMER_REP_METRICS_PORT || 3003;

metricsApp.get('/metrics', async (req, res) => {
  try {
    res.set('Content-Type', promClient.register.contentType);
    res.end(await promClient.register.metrics());
  } catch (err) {
    res.status(500).end(err);
  }
});

metricsApp.get('/health', (req, res) => {
  res.json({ status: 'healthy', service: 'kafka-consumer-rep', timestamp: new Date().toISOString() });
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
  const tracer = trace.getTracer('kafka-consumer-rep');
  const span = tracer.startSpan('consumer.rep.processMessage', {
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
      'consumer.instance': 'rep',
    });
    
    console.log('\n📨 [CONSUMER-REP] Nhận được message mới:');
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
    const processingSpan = tracer.startSpan(`consumer.rep.process.${messageType}`);
    
    try {
      switch (messageType) {
        case 'welcome':
          console.log('🎉 [CONSUMER-REP] Welcome message detected!');
          processingSpan.setAttributes({ 'message.processing.type': 'welcome', 'consumer.instance': 'rep' });
          break;
        case 'info':
          console.log('ℹ️  [CONSUMER-REP] Info message received');
          processingSpan.setAttributes({ 'message.processing.type': 'info', 'consumer.instance': 'rep' });
          break;
        case 'status':
          console.log('📊 [CONSUMER-REP] Status update received');
          processingSpan.setAttributes({ 'message.processing.type': 'status', 'consumer.instance': 'rep' });
          break;
        case 'user-input':
          console.log('💬 [CONSUMER-REP] User input message');
          processingSpan.setAttributes({ 'message.processing.type': 'user-input', 'consumer.instance': 'rep' });
          break;
        case 'stream':
          console.log('🌊 [CONSUMER-REP] Streaming message #', messageData.counter);
          processingSpan.setAttributes({ 
            'message.processing.type': 'stream',
            'message.stream.counter': messageData.counter,
            'consumer.instance': 'rep'
          });
          break;
        default:
          console.log('❓ [CONSUMER-REP] Unknown message type:', messageType);
          processingSpan.setAttributes({ 'message.processing.type': 'unknown', 'consumer.instance': 'rep' });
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
    kafkaConsumerRepMessagesTotal.inc({ 
      topic: topic || 'unknown', 
      message_type: messageType, 
      status: 'success' 
    });
    kafkaConsumerRepProcessingLatency.observe({ 
      topic: topic || 'unknown', 
      message_type: messageType 
    }, duration / 1000);
    
    // OpenTelemetry metrics
    consumedMessageRepCounter.add(1, { 
      topic: topic || 'unknown', 
      message_type: messageType,
      status: 'success'
    });
    processingRepLatency.record(duration, { 
      topic: topic || 'unknown', 
      message_type: messageType 
    });

    span.setStatus({ code: 1 });
    return true;

  } catch (error) {
    const duration = Date.now() - startTime;
    
    // Error metrics
    kafkaConsumerRepMessagesTotal.inc({ 
      topic: topic || 'unknown', 
      message_type: 'unknown', 
      status: 'error' 
    });
    kafkaConsumerRepProcessingLatency.observe({ 
      topic: topic || 'unknown', 
      message_type: 'unknown' 
    }, duration / 1000);

    span.recordException(error);
    span.setStatus({ code: 2, message: error.message });
    
    console.error('❌ [CONSUMER-REP] Lỗi khi xử lý message:', error);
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
    kafkaConsumerRepConnectionStatus.set(1);
    console.log('✅ [CONSUMER-REP] Đã kết nối thành công đến Kafka!');
    
    // Subscribe topic
    await consumer.subscribe({ 
      topic: TOPIC_NAME, 
      fromBeginning: false // Chỉ nhận messages mới
    });
    
    console.log(`👂 [CONSUMER-REP] Đang lắng nghe topic: ${TOPIC_NAME}`);
    console.log('🔍 [CONSUMER-REP] Consumer Group:', CONSUMER_GROUP);
    console.log('⏳ [CONSUMER-REP] Chờ messages... (Ctrl+C để dừng)\n');
    
    // Bắt đầu consume
    await consumer.run({
      eachMessage: async ({ topic, partition, message }) => {
        await processMessage(message, topic, partition);
      },
    });
    
  } catch (error) {
    kafkaConsumerRepConnectionStatus.set(0);
    console.error('❌ [CONSUMER-REP] Lỗi khi chạy consumer:', error);
    await consumer.disconnect();
  }
};

// Hàm chạy consumer và đọc từ đầu
const runConsumerFromBeginning = async () => {
  try {
    await consumer.connect();
    kafkaConsumerRepConnectionStatus.set(1);
    console.log('✅ [CONSUMER-REP] Đã kết nối thành công đến Kafka!');
    
    await consumer.subscribe({ 
      topic: TOPIC_NAME, 
      fromBeginning: true // Đọc tất cả messages từ đầu
    });
    
    console.log(`📚 [CONSUMER-REP] Đọc tất cả messages từ đầu topic: ${TOPIC_NAME}`);
    console.log('🔍 [CONSUMER-REP] Consumer Group:', CONSUMER_GROUP);
    console.log('⏳ [CONSUMER-REP] Đang xử lý...\n');
    
    await consumer.run({
      eachMessage: async ({ topic, partition, message }) => {
        await processMessage(message, topic, partition);
      },
    });
    
  } catch (error) {
    kafkaConsumerRepConnectionStatus.set(0);
    console.error('❌ [CONSUMER-REP] Lỗi khi chạy consumer:', error);
    await consumer.disconnect();
  }
};

// Hàm chạy consumer với batch processing
const runBatchConsumer = async () => {
  try {
    await consumer.connect();
    kafkaConsumerRepConnectionStatus.set(1);
    console.log('✅ [CONSUMER-REP] Đã kết nối thành công đến Kafka!');
    
    await consumer.subscribe({ 
      topic: TOPIC_NAME, 
      fromBeginning: false 
    });
    
    console.log(`📦 [CONSUMER-REP] Bắt đầu batch consumer cho topic: ${TOPIC_NAME}`);
    console.log('🔍 [CONSUMER-REP] Consumer Group:', CONSUMER_GROUP);
    console.log('⏳ [CONSUMER-REP] Chờ batch messages...\n');
    
    await consumer.run({
      eachBatch: async ({ batch }) => {
        console.log(`📥 [CONSUMER-REP] Nhận được batch với ${batch.messages.length} messages`);
        
        for (const message of batch.messages) {
          await processMessage(message, batch.topic, batch.partition);
        }
        
        console.log('✅ [CONSUMER-REP] Đã xử lý xong batch\n');
      },
    });
    
  } catch (error) {
    kafkaConsumerRepConnectionStatus.set(0);
    console.error('❌ [CONSUMER-REP] Lỗi khi chạy batch consumer:', error);
    await consumer.disconnect();
  }
};

// Hàm chạy consumer với commit thủ công
const runManualCommitConsumer = async () => {
  try {
    await consumer.connect();
    kafkaConsumerRepConnectionStatus.set(1);
    console.log('✅ [CONSUMER-REP] Đã kết nối thành công đến Kafka!');
    
    await consumer.subscribe({ 
      topic: TOPIC_NAME, 
      fromBeginning: false 
    });
    
    console.log(`🎯 [CONSUMER-REP] Manual commit consumer cho topic: ${TOPIC_NAME}`);
    console.log('🔍 [CONSUMER-REP] Consumer Group:', CONSUMER_GROUP);
    console.log('⏳ [CONSUMER-REP] Chờ messages...\n');
    
    await consumer.run({
      eachMessage: async ({ topic, partition, message }) => {
        const success = await processMessage(message, topic, partition);
        
        if (success) {
          // Commit message thành công
          console.log('✅ [CONSUMER-REP] Message processed and committed');
        } else {
          console.log('⚠️  [CONSUMER-REP] Message processing failed, skipping commit');
        }
      },
    });
    
  } catch (error) {
    kafkaConsumerRepConnectionStatus.set(0);
    console.error('❌ [CONSUMER-REP] Lỗi khi chạy manual commit consumer:', error);
    await consumer.disconnect();
  }
};

// Hàm hiển thị thông tin consumer
const showConsumerInfo = async () => {
  try {
    const admin = kafka.admin();
    await admin.connect();
    
    console.log('📊 [CONSUMER-REP] Thông tin Kafka Consumer Replication:');
    console.log('┌─────────────────────────────────────');
    console.log('│ Broker:', 'localhost:9092');
    console.log('│ Topic:', TOPIC_NAME);
    console.log('│ Consumer Group:', CONSUMER_GROUP);
    console.log('│ Client ID:', 'demo-consumer-rep');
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
    console.error('❌ [CONSUMER-REP] Lỗi khi lấy thông tin consumer:', error);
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
  console.log('\n⏹️ [CONSUMER-REP] Đang dừng consumer...');
  try {
    kafkaConsumerRepConnectionStatus.set(0);
    await consumer.disconnect();
    console.log('✅ [CONSUMER-REP] Consumer đã dừng thành công');
    process.exit(0);
  } catch (error) {
    console.error('❌ [CONSUMER-REP] Lỗi khi dừng consumer:', error);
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
