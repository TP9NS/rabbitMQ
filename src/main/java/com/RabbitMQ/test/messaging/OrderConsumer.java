package com.RabbitMQ.test.messaging;

import com.RabbitMQ.test.config.RabbitMQConfig;
import com.RabbitMQ.test.service.OrderService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.stereotype.Component;

@Slf4j
@Component
@RequiredArgsConstructor
public class OrderConsumer {

    private final OrderService orderService;

    @RabbitListener(queues = RabbitMQConfig.QUEUE_ORDER)
    public void handleOrder(OrderMessage message) {
        log.info("📥 [Consumer] 메시지 수신 | orderId={} product='{}' qty={} price={}",
                message.getOrderId(), message.getProductName(), message.getQuantity(), message.getPrice());

        try {
            orderService.processOrder(message.getOrderId());
        } catch (Exception e) {
            log.error("❌ [Consumer] 처리 중 예외 발생 | orderId={} error={}",
                    message.getOrderId(), e.getMessage(), e);
            throw e; // DLQ로 라우팅
        }
    }
}
