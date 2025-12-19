# 🚀 Hướng Dẫn Nhanh - Kafka Demo

## ✅ Các Vấn Đề Đã Sửa

### 1. **Loại bỏ cấu hình không cần thiết**
- ❌ Xóa Promtail (không cần cho demo cơ bản)
- ✅ Đơn giản hóa Loki config (giảm 70% độ phức tạp)
- ✅ Đơn giản hóa Prometheus config (scrape interval: 5s → 15s)
- ✅ Đơn giản hóa Tempo config (loại bỏ remote_write không dùng)

### 2. **Fix lỗi Producer/Consumer không hoạt động**
- ✅ Fix lỗi parse JSON trong producer (message.value.type → cần parse trước)
- ✅ Thêm producer.connect() cho sendSingleMessage()
- ✅ Thêm producer.connect() cho startStreaming()

## 📋 Checklist Trước Khi Chạy

### Bước 1: Khởi động Kafka Stack
```bash
# Từ thư mục gốc
docker-compose up -d

# Kiểm tra tất cả containers đang chạy
docker-compose ps

# Bạn sẽ thấy:
# ✅ kafka-broker
# ✅ kafka-exporter
# ✅ prometheus
# ✅ tempo
# ✅ grafana
# ✅ loki
```

### Bước 2: Cài Dependencies
```bash
# Producer
cd code/producer
npm install

# Consumer (terminal mới)
cd code/consumer
npm install
```

### Bước 3: Tạo Topic (tự động)
Topic `demo-messages` sẽ được tạo tự động khi producer chạy lần đầu.

## 🎯 Test Producer & Consumer

### Test 1: Demo Basic (Khuyến nghị bắt đầu từ đây)

**Terminal 1 - Consumer:**
```bash
cd code/consumer
npm start
```
Bạn sẽ thấy:
```
✅ Consumer đã kết nối thành công đến Kafka!
👂 Đang lắng nghe topic: demo-messages
⏳ Chờ messages...
```

**Terminal 2 - Producer:**
```bash
cd code/producer
npm start
```
Bạn sẽ thấy:
```
🔌 Đang kết nối tới Kafka...
✅ Đã kết nối tới Kafka thành công!
🚀 Bắt đầu gửi demo messages...
📤 Đã gửi welcome message thành công!
📤 Đã gửi info message thành công!
📤 Đã gửi status message thành công!
```

**Terminal 1 - Consumer sẽ nhận:**
```
📨 Nhận được message mới:
┌─────────────────────────────────────────────────
│ Topic: demo-messages
│ Message: Chào mừng bạn đến với Kafka Demo!
│ Type: welcome
└─────────────────────────────────────────────────
🎉 Welcome message detected!
```

✅ **Nếu thấy output như trên = Pub/Sub đang hoạt động!**

### Test 2: Streaming Messages

**Terminal 1 - Consumer đang chạy**

**Terminal 2 - Producer streaming:**
```bash
cd code/producer
npm run stream
```

Bạn sẽ thấy messages được gửi mỗi 2 giây:
```
📤 Đã gửi stream message thành công! (counter: 1)
📤 Đã gửi stream message thành công! (counter: 2)
📤 Đã gửi stream message thành công! (counter: 3)
...
```

Nhấn `Ctrl+C` để dừng.

### Test 3: Single Message

**Terminal 1 - Consumer đang chạy**

**Terminal 2 - Gửi message đơn:**
```bash
cd code/producer
npm run single "Hello từ producer!"
```

Consumer sẽ nhận ngay lập tức.

## 🔍 Kiểm Tra Monitoring

### Metrics Endpoints
```bash
# Producer metrics
curl http://localhost:3001/metrics

# Consumer metrics
curl http://localhost:3002/metrics

# Health checks
curl http://localhost:3001/health
curl http://localhost:3002/health
```

### Grafana Dashboard
1. Mở: http://localhost:3000
2. Explore → Chọn Prometheus
3. Query: `kafka_producer_messages_total`
4. Bạn sẽ thấy metrics real-time

### Tempo Tracing
1. Mở Grafana: http://localhost:3000
2. Explore → Chọn Tempo
3. Search → Tìm traces từ kafka-producer hoặc kafka-consumer

## ❓ Troubleshooting

### Vấn đề 1: Consumer không nhận message
**Nguyên nhân:** Consumer chưa chạy khi producer gửi messages

**Giải pháp:**
```bash
# Consumer đọc từ đầu
cd code/consumer
npm run from-beginning
```

### Vấn đề 2: Connection Error
```
❌ Lỗi: BrokerNotAvailableError
```

**Giải pháp:**
```bash
# Kiểm tra Kafka đang chạy
docker-compose ps kafka-broker

# Xem logs
docker-compose logs kafka-broker

# Restart nếu cần
docker-compose restart kafka-broker
```

### Vấn đề 3: Port Conflicts
```
Error: listen EADDRINUSE :::3001
```

**Giải pháp:**
```bash
# Thay đổi port
PRODUCER_METRICS_PORT=3003 npm start
CONSUMER_METRICS_PORT=3004 npm start
```

### Vấn đề 4: Topic không tồn tại
```bash
# List topics
docker exec kafka-broker kafka-topics --bootstrap-server localhost:9092 --list

# Tạo topic thủ công nếu cần
docker exec kafka-broker kafka-topics --bootstrap-server localhost:9092 --create --topic demo-messages --partitions 3 --replication-factor 1
```

## 📊 Xem Kafka Internals

### List Topics
```bash
docker exec kafka-broker kafka-topics --bootstrap-server localhost:9092 --list
```

### Describe Topic
```bash
docker exec kafka-broker kafka-topics --bootstrap-server localhost:9092 --describe --topic demo-messages
```

### Consumer Groups
```bash
docker exec kafka-broker kafka-consumer-groups --bootstrap-server localhost:9092 --list
docker exec kafka-broker kafka-consumer-groups --bootstrap-server localhost:9092 --describe --group demo-consumer-group
```

## 🎓 Kịch Bản Test Đầy Đủ

### Scenario 1: Basic Flow
1. ✅ Start Kafka: `docker-compose up -d`
2. ✅ Start Consumer: `cd code/consumer && npm start`
3. ✅ Start Producer: `cd code/producer && npm start`
4. ✅ Verify messages trong consumer terminal
5. ✅ Check metrics: `curl localhost:3001/metrics`

### Scenario 2: Streaming
1. ✅ Consumer đang chạy từ Scenario 1
2. ✅ Producer streaming: `npm run stream`
3. ✅ Xem messages real-time
4. ✅ Ctrl+C để dừng
5. ✅ Check Grafana traces

### Scenario 3: Multiple Consumers
1. ✅ Start Consumer 1: Terminal 1
2. ✅ Start Consumer 2: Terminal 2 (same consumer group)
3. ✅ Start Producer streaming: Terminal 3
4. ✅ Messages sẽ được phân chia cho 2 consumers (load balancing)

## 🚀 Production Checklist (Tương lai)

- [ ] Enable Kafka SASL/SSL authentication
- [ ] Add proper error handling và retry logic
- [ ] Configure proper retention policies
- [ ] Set up alerting rules trong Prometheus
- [ ] Enable Grafana authentication
- [ ] Use environment-specific configs
- [ ] Add CI/CD pipeline
- [ ] Configure backup strategy

## 📝 Notes Quan Trọng

1. **Consumer phải chạy TRƯỚC producer** nếu không muốn mất messages
2. **Hoặc dùng `npm run from-beginning`** để đọc lại từ đầu
3. **Metrics port mặc định**: Producer 3001, Consumer 3002
4. **Kafka port**: 9092 (external), 29092 (internal containers)
5. **Topic**: demo-messages (3 partitions, replication factor 1)

## ✅ Quick Verification

Chạy các lệnh này để verify mọi thứ hoạt động:

```bash
# 1. Check containers
docker-compose ps

# 2. Check Kafka
docker exec kafka-broker kafka-topics --bootstrap-server localhost:9092 --list

# 3. Check metrics
curl -s http://localhost:3001/health | jq
curl -s http://localhost:3002/health | jq

# 4. Check Prometheus targets
curl -s http://localhost:9090/api/v1/targets | jq '.data.activeTargets[] | {job: .labels.job, health: .health}'

# 5. Check Grafana
curl -s http://localhost:3000/api/health
```

Tất cả phải return status healthy/up! 🎉

---

**Chúc bạn test thành công!** 🚀
