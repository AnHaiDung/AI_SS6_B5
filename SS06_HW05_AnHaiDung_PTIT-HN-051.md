I. Ý ĐỒ THIẾT KẾ QUY TRÌNH 3 BƯỚC

Bước 1: Khảo sát hạ tầng (Broker) để chọn ra nền tảng phù hợp cho kiến trúc Event-Driven.

Bước 2: Đưa ra kịch bản rủi ro thực tế (Sập nguồn, trùng lặp) để thiết kế giải pháp an toàn dữ liệu (Idempotency) bằng Redis.

Bước 3: Hiện thực hóa giải pháp bằng mã nguồn Java Spring Boot, có xử lý lỗi nâng cao (Retry/DLQ).

II. NỘI DUNG 3 PROMPT THIẾT KẾ

Prompt Bước 1

Plaintext



[Vai trò] System Designer

[Mục tiêu] So sánh Apache Kafka và RabbitMQ để chọn Broker cho sự kiện OrderCompletedEvent.

[Bối cảnh] Hệ thống thương mại điện tử cần gửi event sang dịch vụ Email, Tích điểm, và Nhà kho.

[Yêu cầu] Lập bảng so sánh ngắn gọn về: Hiệu năng (Throughput), Khả năng mở rộng (Scalability), và Độ tin cậy (Reliability).

Prompt Bước 2

Plaintext



[Vai trò] System Designer

[Mục tiêu] Giải quyết kịch bản lỗi: Dịch vụ Email sập 3 tiếng.

[Yêu cầu] Trả lời 2 ý ngắn gọn:

1. Tin nhắn trên Broker có bị mất không?

2. Khi hoạt động trở lại, làm sao để chống gửi trùng email (Idempotency)? Đề xuất giải pháp dùng Redis làm Idempotency Key Store.

Prompt Bước 3

Plaintext



[Vai trò] Senior Developer (Áp dụng Chain of Thought - Suy nghĩ từng bước)

[Mục tiêu] Viết Java Spring Boot Kafka Consumer (OrderEventListener) sử dụng @KafkaListener.

[Ràng buộc] 

- Check Idempotency Key qua RedisTemplate trước khi gửi Mail.

- Nếu lỗi Mail Server: Tự động Retry 3 lần, nếu vẫn lỗi thì đẩy vào Dead Letter Queue (DLQ).

- Dùng @Slf4j để ghi log.

III. MINH CHỨNG CHẠY THỰC TẾ (LOG PHẢN HỒI CỦA AI)

LOG PHẢN HỒI - BƯỚC 1: TƯ VẤN BROKER

Tiêu chíApache KafkaRabbitMQHiệu năng (Throughput)Cực cao (Triệu/s): Dựa trên Append-only log, ghi đĩa tuần tự.Cao (Chục nghìn/s): Dựa trên RAM, chậm hơn khi hàng đợi bị phình to.Mở rộng (Scalability)Rất tốt: Chia dạng Partition, phân tán dễ dàng sang nhiều Node.Trung bình: Mở rộng theo cụm (Cluster) phức tạp hơn khi lượng dữ liệu lớn.Độ tin cậy (Reliability)Rất cao: Lưu trữ bền vững trên đĩa mặc định, có thể đọc lại dữ liệu cũ.Tốt: Hỗ trợ ACK/NACK, tin nhắn mất nếu không cấu hình Durable.

Chốt giải pháp: Chọn Kafka nếu hệ thống cần throughput lớn và lưu trữ log để replay. Chọn RabbitMQ nếu cần định tuyến (Routing) tin nhắn phức tạp, linh hoạt.

LOG PHẢN HỒI - BƯỚC 2: XỬ LÝ SẬP HỆ THỐNG & IDEMPOTENCY

Tin nhắn có mất không?

Không mất, với điều kiện: Cấu hình Kafka lưu trữ đĩa (hoặc RabbitMQ Durable Queue) và Email Service chưa gửi cơ chế xác nhận (ACK) cho các tin nhắn chưa xử lý thành công. Tin nhắn vẫn nằm chờ trên Broker.

Giải pháp chống trùng bằng Redis (Idempotency):

Bước 1: Mỗi OrderCompletedEvent bắt buộc phải kèm theo một eventId duy nhất.

Bước 2: Khi Email Service nhận event, việc đầu tiên là kiểm tra xem eventId này đã tồn tại trong Redis chưa (Sử dụng hàm SETNX eventId "PROCESSING" với TTL = 24h).

Bước 3: Nếu Redis trả về 0 (Đã tồn tại) -> Bỏ qua vì event đã hoặc đang được xử lý. Nếu Redis trả về 1 (Chưa tồn tại) -> Tiến hành gửi Email -> Cập nhật trạng thái thành "SUCCESS".

LOG PHẢN HỒI - BƯỚC 3: MÃ NGUỒN KAFKA CONSUMER (CoT)

Suy nghĩ từng bước (Chain of Thought):

Nhận Event từ @KafkaListener.

Kiểm tra trùng lặp trên Redis bằng setIfAbsent. Nếu trùng, log cảnh báo và return.

Thực hiện gọi dịch vụ gửi Mail trong khối try-catch.

Nếu lỗi, áp dụng cơ chế Retry. Spring Kafka hỗ trợ @RetryableTopic để cấu hình số lần retry và tự động chuyển sang DLQ.

Mã nguồn hoàn chỉnh:

Java



package com.example.event.listener;import lombok.extern.slf4j.Slf4j;import org.springframework.data.redis.core.StringRedisTemplate;import org.springframework.kafka.annotation.DltHandler;import org.springframework.kafka.annotation.KafkaListener;import org.springframework.kafka.annotation.RetryableTopic;import org.springframework.kafka.support.KafkaHeaders;import org.springframework.messaging.handler.annotation.Header;import org.springframework.retry.annotation.Backoff;import org.springframework.stereotype.Component;import java.time.Duration;@Component@Slf4jpublic class OrderEventListener {



    private final StringRedisTemplate redisTemplate;

    private final EmailService emailService;



    public OrderEventListener(StringRedisTemplate redisTemplate, EmailService emailService) {

        this.redisTemplate = redisTemplate;

        this.emailService = emailService;

    }



    @RetryableTopic(

            attempts = "3",

            backoff = @Backoff(delay = 2000, multiplier = 2.0),

            dltTopicSuffix = "-dlq"

    )

    @KafkaListener(topics = "order-completed-topic", groupId = "email-service-group")

    public void listenOrderCompleted(String eventPayload, @Header(KafkaHeaders.RECEIVED_KEY) String eventId) {

        log.info("Nhan duoc su kien don hang hoan tat. Event ID: {}", eventId);



        Boolean isFirstTime = redisTemplate.opsForValue()

                .setIfAbsent("idempotency:email:" + eventId, "PROCESSING", Duration.ofHours(24));



        if (Boolean.FALSE.equals(isFirstTime)) {

            log.warn("Event ID: {} da duoc xu ly hoac dang xu ly. Bo qua de tranh trung lap!", eventId);

            return;

        }



        try {

            emailService.sendEmail(eventPayload);

            

            redisTemplate.opsForValue().set("idempotency:email:" + eventId, "SUCCESS", Duration.ofHours(24));

            log.info("Xu ly va gui Email thanh cong cho Event ID: {}", eventId);

            

        } catch (Exception e) {

            redisTemplate.delete("idempotency:email:" + eventId);

            log.error("Loi khi gui email cho Event ID: {}. Chuan bi kich hoat Retry. Loi: {}", eventId, e.getMessage());

            throw e;

        }

    }



    @DltHandler

    public void handleDlt(String eventPayload, @Header(KafkaHeaders.RECEIVED_KEY) String eventId) {

        log.error("XU LY THAT BAI HOAN TOAN: Event ID {} da bi day vao Dead Letter Queue (DLQ). Payload: {}", eventId, eventPayload);

    }

}