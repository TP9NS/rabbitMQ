package com.RabbitMQ.test.messaging;

import com.RabbitMQ.test.config.RabbitMQConfig;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.stereotype.Component;

@Slf4j
@Component
@RequiredArgsConstructor
public class OrderProducer {

    private final RabbitTemplate rabbitTemplate;

    public void sendOrder(OrderMessage message) {
        log.info("📤 [Producer] RabbitMQ 큐 발행 | orderId={} product='{}' qty={} price={}",
                message.getOrderId(), message.getProductName(), message.getQuantity(), message.getPrice());

        rabbitTemplate.convertAndSend(
                RabbitMQConfig.EXCHANGE_ORDER,
                RabbitMQConfig.ROUTING_KEY,
                message
        );

        log.info("✅ [Producer] 발행 완료 | exchange={} routingKey={}",
                RabbitMQConfig.EXCHANGE_ORDER, RabbitMQConfig.ROUTING_KEY);
    }
}
