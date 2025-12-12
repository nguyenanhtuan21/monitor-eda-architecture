# Kafka Consumer Demo

Đây là một ứng dụng demo Node.js để làm Kafka Consumer, subscribe messages từ producer trong thư mục `code-demo/producer`.

## Yêu cầu

1. Node.js đã được cài đặt
2. Container Kafka đang chạy (sử dụng `docker-compose up -d` trong thư mục `kafka/`)
3. Package `kafkajs` đã được cài đặt (đã có trong `package.json`)
4. Producer có thể đang chạy để test

## Cài đặt

```bash
# Di chuyển đến thư mục consumer
cd code-demo/consumer

# Cài đặt dependencies (nếu chưa cài)
npm install
```

## Cấu hình

Consumer được cấu hình để kết nối đến:
- **Broker**: `localhost:9092`
- **Topic**: `demo-messages` (phải khớp với producer)
- **Consumer Group**: `demo-consumer-group`
- **Client ID**: `demo-consumer`

## Sử dụng

### 1. Chạy consumer cơ bản
Lắng nghe messages mới:

```bash
npm start
# hoặc
npm run listen
# hoặc
node consumer.js
```

### 2. Đọc messages từ đầu
Đọc tất cả messages có trong topic:

```bash
npm run from-beginning
# hoặc
node consumer.js from-beginning
```

### 3. Batch processing
Xử lý messages theo batch:

```bash
npm run batch
# hoặc
node consumer.js batch
```

### 4. Manual commit
Consumer với commit thủ công:

```bash
npm run manual
# hoặc
node consumer.js manual
```

### 5. Xem thông tin
Hiển thị thông tin consumer và topic:

```bash
npm run info
# hoặc
node consumer.js info
```

## Định dạng Message Display

Consumer sẽ hiển thị messages với định dạng chi tiết:

```
📨 Nhận được message mới:
┌─────────────────────────────────────────────────
│ Topic: demo-messages
│ Partition: 0
│ Offset: 123
│ Key: message-1
│ Timestamp: 2025-12-11T22:19:54.000Z
├─────────────────────────────────────────────────
│ Headers:
│   source : demo-producer
│   version : 1.0
├─────────────────────────────────────────────────
│ Message Data:
│   ID: 1
│   Type: welcome
│   Message: Chào mừng bạn đến với Kafka!
│   Timestamp: 2025-12-11T22:19:54.000Z
└─────────────────────────────────────────────────

🎉 Welcome message detected!
```

## Message Types và Icons

Consumer xử lý các loại message khác nhau:

- `welcome` → 🎉 Welcome message
- `info` → ℹ️ Info message
- `status` → 📊 Status update
- `user-input` → 💬 User input
- `stream` → 🌊 Streaming message
- `unknown` → ❓ Unknown type

## Workflow Demo hoàn chỉnh

### 1. Khởi động Kafka
```bash
cd kafka
docker-compose up -d
```

### 2. Chạy Consumer
```bash
cd code-demo/consumer
npm start
```

### 3. Chạy Producer (một terminal khác)
```bash
cd code-demo/producer
npm start
```

### 4. Test streaming
Terminal Producer:
```bash
npm run stream
```

Terminal Consumer sẽ nhận được streaming messages real-time.

### 5. Test single message
Terminal Producer:
```bash
npm run single "Hello from producer!"
```

Consumer sẽ nhận và hiển thị message ngay lập tức.

## Consumer Modes

### Standard Mode
- Chỉ nhận messages mới từ thời điểm subscribe
- Auto-commit mặc định
- Xử lý từng message

### From Beginning Mode
- Đọc tất cả messages từ đầu topic
- Hữu ích để debug hoặc test lại
- Auto-commit mặc định

### Batch Mode
- Nhận và xử lý messages theo batch
- Hiệu quả cho high-throughput
- Hiển thị số lượng messages trong mỗi batch

### Manual Commit Mode
- Tự control khi nào commit offset
- Hữu ích cho exact-once processing
- Retry logic có thể implement

## Consumer Groups

Khi chạy nhiều consumer cùng group:
- Messages được phân phối theo round-robin
- Mỗi partition chỉ được consume bởi 1 consumer trong cùng group
- Tự động load balancing

```bash
# Consumer 1
npm start

# Consumer 2 (terminal khác, cùng group)
npm start
```

## Troubleshooting

### Không nhận được messages
1. Kiểm tra Kafka container đang chạy: `docker ps`
2. Kiểm tra topic có tồn tại: `npm run info`
3. Chạy producer để gửi test messages
4. Thử `from-beginning` mode để đọc tất cả messages

### Lỗi kết nối
- Kiểm tra port 9092: `telnet localhost 9092`
- Đảm bảo Kafka container đã khởi động hoàn toàn
- Kiểm consumer group ID có conflict

### Consumer offset issues
- Sử dụng consumer group khác để reset offset
- Dùng `from-beginning` mode để đọc lại từ đầu
- Reset consumer group offset (cần Kafka admin tools)

## Monitoring và Debug

### Xem Consumer Group Status
```bash
# Sử dụng Kafka admin client trong container
docker exec -it kafka-broker kafka-consumer-groups.sh \
  --bootstrap-server localhost:9092 \
  --describe --group demo-consumer-group
```

### Xem Topic Details
```bash
docker exec -it kafka-broker kafka-topics.sh \
  --bootstrap-server localhost:9092 \
  --describe --topic demo-messages
```

## Advanced Features

### Error Handling
- Consumer tự động xử lý JSON parsing errors
- Hiển thị raw message khi parsing failed
- Continue processing các messages khác

### Graceful Shutdown
- Nhận SIGINT (Ctrl+C) và cleanup properly
- Commit các pending offsets trước khi disconnect
- Avoid message loss

### Message Filtering
Consumer có thể filter messages theo:
- Message type
- Headers
- Key patterns
- Content-based routing

## Performance Tips

1. **Batch Processing**: Dùng batch mode cho high throughput
2. **Consumer Groups**: Chạy multiple consumers cho parallel processing
3. **Commit Frequency**: Tune commit strategy cho consistency vs performance
4. **Memory Management**: Monitor memory usage với large messages

## Tiếp theo

1. Tạo multiple consumer groups cho不同的 use cases
2. Implement message filtering và routing
3. Add metrics và monitoring
4. Implement dead-letter queue cho failed messages
5. Add schema validation (Avro/Protobuf)
