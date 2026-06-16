package com.RabbitMQ.test.service;

import com.RabbitMQ.test.config.RabbitMQConfig;
import com.RabbitMQ.test.domain.Order;
import com.RabbitMQ.test.domain.OrderStatus;
import com.RabbitMQ.test.dto.BulkOrderRequest;
import com.RabbitMQ.test.dto.DlqRetryResponse;
import com.RabbitMQ.test.dto.OrderCreateRequest;
import com.RabbitMQ.test.dto.OrderResponse;
import com.RabbitMQ.test.messaging.OrderMessage;
import com.RabbitMQ.test.messaging.OrderProducer;
import com.RabbitMQ.test.repository.OrderRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;

@Slf4j
@Service
@RequiredArgsConstructor
public class OrderService {

    private final OrderRepository orderRepository;
    private final OrderProducer   orderProducer;
    private final RabbitTemplate  rabbitTemplate;

    // 대량 주문 생성 시 랜덤으로 사용할 상품 목록
    private static final String[] PRODUCTS = {
        "MacBook Pro 16인치", "iPhone 15 Pro", "AirPods Pro 2세대",
        "iPad Air M2", "Apple Watch Ultra", "삼성 Galaxy S25",
        "LG 그램 17인치", "Sony WH-1000XM5", "Dell XPS 15"
    };

    // ───────────────────────────────────────────────────────────
    // 주문 생성
    // ───────────────────────────────────────────────────────────

    /**
     * 단건 주문 생성
     * 1. DB에 PENDING 상태로 저장
     * 2. RabbitMQ 큐에 발행 → 즉시 응답 반환 (비동기 처리 시작)
     * 3. 상태를 QUEUED로 업데이트
     */
    @Transactional
    public OrderResponse createOrder(OrderCreateRequest request) {
        log.info("🛒 [Service] 주문 생성 | product='{}' qty={} willFail={}",
                request.getProductName(), request.getQuantity(), request.isWillFail());

        Order order = Order.builder()
                .productName(request.getProductName())
                .quantity(request.getQuantity())
                .price(request.getPrice())
                .status(OrderStatus.PENDING)
                .willFail(request.isWillFail())
                .build();

        Order saved = orderRepository.save(order);
        log.info("💾 [Service] DB 저장 완료 | orderId={} status=PENDING", saved.getId());

        // 큐에 메시지 발행 (이 시점부터 컨슈머가 비동기로 처리 시작)
        OrderMessage message = new OrderMessage(
                saved.getId(), saved.getProductName(),
                saved.getQuantity(), saved.getPrice(), saved.isWillFail()
        );
        orderProducer.sendOrder(message);

        saved.setStatus(OrderStatus.QUEUED);
        orderRepository.save(saved);
        log.info("📬 [Service] 큐 발행 완료 | orderId={} status=QUEUED", saved.getId());

        return OrderResponse.from(saved);
    }

    /**
     * 대량 주문 생성 (DLQ 테스트용)
     * - count만큼 랜덤 상품으로 주문을 생성
     * - failureRate% 확률로 willFail=true 주문을 섞어서 DLQ 흐름 확인 가능
     */
    public List<OrderResponse> createBulkOrders(BulkOrderRequest request) {
        log.info("📦 [Service] 대량 주문 생성 시작 | count={} failureRate={}%",
                request.getCount(), request.getFailureRate());

        List<OrderResponse> results = new ArrayList<>();
        Random random = new Random();

        for (int i = 0; i < request.getCount(); i++) {
            // 랜덤 상품 선택
            String product  = PRODUCTS[random.nextInt(PRODUCTS.length)];
            int    qty      = random.nextInt(5) + 1;
            double price    = (random.nextInt(29) + 1) * 100_000.0; // 10만 ~ 300만
            boolean willFail = random.nextInt(100) < request.getFailureRate();

            Order order = Order.builder()
                    .productName(product)
                    .quantity(qty)
                    .price(price)
                    .status(OrderStatus.PENDING)
                    .willFail(willFail)
                    .build();

            Order saved = orderRepository.save(order);

            OrderMessage message = new OrderMessage(
                    saved.getId(), saved.getProductName(),
                    saved.getQuantity(), saved.getPrice(), willFail
            );
            orderProducer.sendOrder(message);

            saved.setStatus(OrderStatus.QUEUED);
            orderRepository.save(saved);

            log.info("📬 [Bulk] orderId={} product='{}' willFail={} → QUEUED",
                    saved.getId(), product, willFail);

            results.add(OrderResponse.from(saved));
        }

        log.info("✅ [Service] 대량 주문 {}개 생성 완료 (예상 실패: ~{}개)",
                request.getCount(),
                (int)(request.getCount() * request.getFailureRate() / 100.0));

        return results;
    }

    // ───────────────────────────────────────────────────────────
    // 주문 처리 (컨슈머에서 호출)
    // ───────────────────────────────────────────────────────────

    /**
     * 비동기 주문 처리 - OrderConsumer가 호출
     *
     * @Transactional 미사용: 각 save()가 개별 트랜잭션으로 즉시 커밋됨
     * → PROCESSING/FAILED 상태를 DB에서 실시간으로 조회 가능
     * → 예외 발생 시에도 FAILED 상태가 롤백되지 않고 유지됨
     */
    public void processOrder(Long orderId) {
        Order order = orderRepository.findById(orderId)
                .orElseThrow(() -> new IllegalArgumentException("주문 없음: " + orderId));

        // PROCESSING 상태를 즉시 커밋 (API로 조회하면 진행 중 확인 가능)
        order.setStatus(OrderStatus.PROCESSING);
        orderRepository.save(order);
        log.info("⚙️  [Consumer] 처리 시작 | orderId={} product='{}' willFail={}",
                orderId, order.getProductName(), order.isWillFail());

        try {
            // willFail=true면 의도적으로 실패 → DLX → DLQ 흐름 트리거
            if (order.isWillFail()) {
                throw new RuntimeException("강제 실패 시뮬레이션 (willFail=true) | orderId=" + orderId);
            }

            simulateEmailNotification(order);
            simulateInventoryDeduction(order);
            simulatePaymentProcess(order);

            // 모든 단계 완료
            order.setStatus(OrderStatus.COMPLETED);
            order.setProcessedAt(LocalDateTime.now());
            order.setResultMessage("주문이 성공적으로 처리되었습니다.");
            orderRepository.save(order);
            log.info("🎉 [Consumer] 처리 완료 | orderId={}", orderId);

        } catch (Exception e) {
            // 예외 발생: FAILED 상태를 DB에 커밋한 뒤 예외 재던짐
            // → 컨슈머(OrderConsumer)가 이 예외를 받아 Spring AMQP에 nack 전달
            // → DLX(order.dlx) → DLQ(order.dlq)로 메시지 이동
            order.setStatus(OrderStatus.FAILED);
            order.setProcessedAt(LocalDateTime.now());
            order.setResultMessage("처리 실패: " + e.getMessage());
            orderRepository.save(order);
            log.error("❌ [Consumer] 처리 실패 → DLQ 이동 | orderId={} reason={}",
                    orderId, e.getMessage());

            if (e instanceof InterruptedException) Thread.currentThread().interrupt();
            throw new RuntimeException(e.getMessage(), e);
        }
    }

    // ───────────────────────────────────────────────────────────
    // DLQ 재처리
    // ───────────────────────────────────────────────────────────

    /**
     * DLQ에 쌓인 실패 메시지를 메인 큐로 재발행
     *
     * 흐름:
     * 1. order.dlq에서 메시지를 하나씩 꺼냄 (non-blocking, 없으면 null 반환)
     * 2. 해당 주문의 willFail=false로 리셋 (재처리 시 정상 처리되도록)
     * 3. order.exchange로 재발행 → 컨슈머가 다시 처리
     */
    @Transactional
    public DlqRetryResponse retryFromDlq() {
        log.info("♻️  [DLQ] 재처리 시작 | queue={}", RabbitMQConfig.QUEUE_DLQ);

        int retried = 0;

        while (true) {
            // DLQ에서 메시지 1개 꺼냄 (메시지 없으면 즉시 null 반환)
            OrderMessage msg = (OrderMessage) rabbitTemplate
                    .receiveAndConvert(RabbitMQConfig.QUEUE_DLQ);

            if (msg == null) break; // DLQ가 비면 종료

            log.info("♻️  [DLQ] 메시지 수신 | orderId={} product='{}'",
                    msg.getOrderId(), msg.getProductName());

            // DB에서 해당 주문의 willFail 해제 및 상태 리셋
            orderRepository.findById(msg.getOrderId()).ifPresent(order -> {
                order.setWillFail(false);
                order.setStatus(OrderStatus.QUEUED);
                order.setResultMessage("DLQ에서 재시도 중...");
                orderRepository.save(order);
                log.info("♻️  [DLQ] DB 리셋 완료 | orderId={} willFail=false → QUEUED", order.getId());
            });

            // 메시지도 willFail 해제 후 메인 큐로 재발행
            msg.setWillFail(false);
            rabbitTemplate.convertAndSend(
                    RabbitMQConfig.EXCHANGE_ORDER,
                    RabbitMQConfig.ROUTING_KEY,
                    msg
            );
            log.info("♻️  [DLQ] 메인 큐 재발행 완료 | orderId={}", msg.getOrderId());

            retried++;
        }

        String resultMsg = retried == 0
                ? "DLQ가 비어있습니다."
                : retried + "개 메시지를 DLQ에서 메인 큐로 재발행했습니다.";

        log.info("♻️  [DLQ] 재처리 완료 | total={}", retried);
        return new DlqRetryResponse(retried, resultMsg);
    }

    // ───────────────────────────────────────────────────────────
    // 처리 단계 시뮬레이션
    // ───────────────────────────────────────────────────────────

    private void simulateEmailNotification(Order order) throws InterruptedException {
        log.info("📧 [Consumer] 이메일 발송 중... | orderId={}", order.getId());
        Thread.sleep(800);
        log.info("📧 [Consumer] 이메일 발송 완료 | orderId={}", order.getId());
    }

    private void simulateInventoryDeduction(Order order) throws InterruptedException {
        log.info("📦 [Consumer] 재고 차감 중... | orderId={} product='{}' qty={}",
                order.getId(), order.getProductName(), order.getQuantity());
        Thread.sleep(600);
        log.info("📦 [Consumer] 재고 차감 완료 | orderId={}", order.getId());
    }

    private void simulatePaymentProcess(Order order) throws InterruptedException {
        log.info("💳 [Consumer] 결제 처리 중... | orderId={} amount={}원",
                order.getId(), (long)(order.getPrice() * order.getQuantity()));
        Thread.sleep(700);
        log.info("💳 [Consumer] 결제 완료 | orderId={}", order.getId());
    }

    // ───────────────────────────────────────────────────────────
    // 조회
    // ───────────────────────────────────────────────────────────

    @Transactional(readOnly = true)
    public List<OrderResponse> getAllOrders() {
        return orderRepository.findAll().stream().map(OrderResponse::from).toList();
    }

    @Transactional(readOnly = true)
    public OrderResponse getOrder(Long orderId) {
        return orderRepository.findById(orderId)
                .map(OrderResponse::from)
                .orElseThrow(() -> new IllegalArgumentException("주문 없음: " + orderId));
    }

    @Transactional(readOnly = true)
    public List<OrderResponse> getOrdersByStatus(OrderStatus status) {
        return orderRepository.findByStatus(status).stream().map(OrderResponse::from).toList();
    }
}
