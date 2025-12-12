# Kafka Producer Demo

Đây là một ứng dụng demo Node.js để làm Kafka Producer, kết nối đến container Kafka đã được setup ở thư mục `kafka/`.

## Yêu cầu

1. Node.js đã được cài đặt
2. Container Kafka đang chạy (sử dụng `docker-compose up -d` trong thư mục `kafka/`)
3. Package `kafkajs` đã được cài đặt (đã có trong `package.json`)

## Cài đặt

```bash
# Di chuyển đến thư mục producer
cd code-demo/producer

# Cài đặt dependencies (nếu chưa cài)
npm install
```

## Cấu hình

Producer được cấu hình để kết nối đến:
- **Broker**: `localhost:9092`
- **Topic**: `demo-messages`
- **Client ID**: `demo-producer`

## Sử dụng

### 1. Chạy demo cơ bản
Gửi 3 messages mẫu:

```bash
npm start
# hoặc
npm run demo
# hoặc
node producer.js
```

### 2. Gửi message đơn lẻ
Gửi một message với nội dung tùy chỉnh:

```bash
npm run single "Nội dung message của bạn"
# hoặc
node producer.js single "Hello Kafka!"
```

### 3. Streaming messages
Gửi messages liên tục mỗi 2 giây (mặc định 30 giây):

```bash
npm run stream
# hoặc
node producer.js stream

# Tùy chỉnh khoảng thời gian (ms)
npm run stream 5000  # 5 giây
# hoặc
node producer.js stream 1000  # 1 giây
```

## Cấu trúc Message

Mỗi message được gửi có cấu trúc JSON:

```json
{
  "id": 12345,
  "message": "Nội dung message",
  "timestamp": "2025-12-11T22:07:55.000Z",
  "type": "welcome|info|status|user-input|stream"
}
```

Headers thêm vào:
- `source`: "demo-producer"
- `version`: "1.0"
- `stream-id`: "demo-stream" (chỉ với streaming mode)

## Kiểm tra kết quả

Sau khi chạy producer, bạn có thể kiểm tra messages đã được gửi bằng cách:

1. Sử dụng Kafka console consumer (nếu có cài Kafka tools):
```bash
docker exec -it kafka-broker kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic demo-messages --from-beginning
```

2. Tạo consumer demo (sẽ có trong phần consumer demo)

## Troubleshooting

### Lỗi kết nối
- Kiểm tra container Kafka đang chạy: `docker ps`
- Kiểm tra port 9092 có available: `telnet localhost 9092`
- Đảm bảo Kafka container đã khởi động hoàn toàn (chờ khoảng 30-60 giây sau khi `docker-compose up -d`)

### Lỗi timeout
- Tăng timeout trong cấu hình nếu cần
- Kiểm tra network connection đến Kafka container

## Các modes hoạt động

1. **Demo Mode**: Gửi 3 messages mẫu và disconnect
2. **Single Mode**: Gửi 1 message và disconnect
3. **Streaming Mode**: Gửi messages liên tục, hỗ trợ Ctrl+C để dừng

## Kích hoạt Kafka

Trước khi chạy producer, đảm bảo Kafka container đang hoạt động:

```bash
# Di chuyển đến thư mục kafka
cd kafka

# Khởi động Kafka container
docker-compose up -d

# Kiểm tra container đang chạy
docker ps

# Xem logs (nếu cần)
docker-compose logs -f kafka
```

## Tiếp theo

Sau khi producer hoạt động, bạn có thể:
1. Tạo consumer để nhận messages
2. Tạo producer cho các use case khác
3. Thêm error handling và retry logic
4. Implement schema validation
