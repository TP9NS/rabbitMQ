package com.RabbitMQ.test.config;

import org.springframework.amqp.core.*;
import org.springframework.amqp.rabbit.connection.ConnectionFactory;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.amqp.support.converter.DefaultJacksonJavaTypeMapper;
import org.springframework.amqp.support.converter.JacksonJsonMessageConverter;
import org.springframework.amqp.support.converter.MessageConverter;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * RabbitMQ 인프라 설정
 *
 * 정상 흐름:
 *   Producer → [order.exchange] --"order.created"--> [order.queue] → Consumer
 *
 * 실패 흐름 (DLX):
 *   Consumer 예외 발생 → nack → [order.queue] --x-dead-letter--> [order.dlx] --"order.failed"--> [order.dlq]
 *
 * 재처리 흐름:
 *   [order.dlq] → DLQ Retry API → [order.exchange] → [order.queue] → Consumer
 */
@Configuration
public class RabbitMQConfig {

    // ─── 메인 큐 ────────────────────────────────────────────────
    public static final String QUEUE_ORDER    = "order.queue";
    public static final String EXCHANGE_ORDER = "order.exchange";
    public static final String ROUTING_KEY    = "order.created";

    // ─── Dead Letter (실패 메시지 보관) ─────────────────────────
    public static final String QUEUE_DLQ       = "order.dlq";
    public static final String EXCHANGE_DLX    = "order.dlx";       // Dead Letter Exchange
    public static final String ROUTING_KEY_DLQ = "order.failed";    // DLQ 바인딩 키

    // ───────────────────────────────────────────────────────────
    // 큐 선언
    // ───────────────────────────────────────────────────────────

    /**
     * 메인 주문 큐
     * - durable: 서버 재시작 시에도 큐 유지
     * - x-dead-letter-exchange: 처리 실패(nack) 시 메시지를 넘길 DLX
     * - x-dead-letter-routing-key: DLX에서 DLQ로 라우팅할 때 사용할 키
     */
    @Bean
    public Queue orderQueue() {
        return QueueBuilder.durable(QUEUE_ORDER)
                .withArgument("x-dead-letter-exchange", EXCHANGE_DLX)
                .withArgument("x-dead-letter-routing-key", ROUTING_KEY_DLQ)
                .build();
    }

    /**
     * Dead Letter Queue
     * - 처리에 실패한 메시지가 자동으로 여기에 쌓임
     * - 운영 환경에서는 알림, 수동 확인, 재처리 등에 활용
     */
    @Bean
    public Queue deadLetterQueue() {
        return QueueBuilder.durable(QUEUE_DLQ).build();
    }

    // ───────────────────────────────────────────────────────────
    // Exchange 선언
    // ───────────────────────────────────────────────────────────

    /**
     * 메인 Exchange (Direct)
     * - Producer가 메시지를 던지는 진입점
     * - routing key "order.created"로 order.queue에 전달
     */
    @Bean
    public DirectExchange orderExchange() {
        return new DirectExchange(EXCHANGE_ORDER);
    }

    /**
     * Dead Letter Exchange (Direct)
     * - order.queue에서 실패한 메시지를 받아서 order.dlq로 라우팅
     * - 빈 문자열("") 기본 exchange 대신 명시적 DLX를 사용해 흐름을 명확하게 표현
     */
    @Bean
    public DirectExchange deadLetterExchange() {
        return new DirectExchange(EXCHANGE_DLX);
    }

    // ───────────────────────────────────────────────────────────
    // 바인딩 (Exchange → Queue 연결)
    // ───────────────────────────────────────────────────────────

    /**
     * 메인 바인딩: order.exchange + "order.created" → order.queue
     */
    @Bean
    public Binding orderBinding(Queue orderQueue, DirectExchange orderExchange) {
        return BindingBuilder.bind(orderQueue).to(orderExchange).with(ROUTING_KEY);
    }

    /**
     * DLQ 바인딩: order.dlx + "order.failed" → order.dlq
     */
    @Bean
    public Binding dlqBinding(Queue deadLetterQueue, DirectExchange deadLetterExchange) {
        return BindingBuilder.bind(deadLetterQueue).to(deadLetterExchange).with(ROUTING_KEY_DLQ);
    }

    // ───────────────────────────────────────────────────────────
    // 메시지 변환 & 템플릿
    // ───────────────────────────────────────────────────────────

    /**
     * Jackson JSON 컨버터
     * - Java 객체(OrderMessage) ↔ JSON 직렬화/역직렬화 담당
     * - @RabbitListener: 메시지 헤더(__TypeId__)로 타입을 추론하므로 신뢰 검사 없이 동작
     * - receiveAndConvert(): 직접 풀링 시 클래스 검증이 발생하므로 신뢰 패키지를 명시해야 함
     */
    @Bean
    public MessageConverter jsonMessageConverter() {
        JacksonJsonMessageConverter converter = new JacksonJsonMessageConverter();

        // DLQ 재처리 시 receiveAndConvert()가 OrderMessage를 역직렬화할 수 있도록 허용
        DefaultJacksonJavaTypeMapper typeMapper = new DefaultJacksonJavaTypeMapper();
        // "*" = 모든 패키지 허용 (와일드카드는 정확한 패키지명과 매칭되지 않아 "*"로 전체 허용)
        typeMapper.setTrustedPackages("*");
        converter.setJavaTypeMapper(typeMapper);

        return converter;
    }

    /**
     * RabbitTemplate - 메시지 발행에 사용
     * - JSON 컨버터를 주입해 객체를 그대로 send할 수 있게 설정
     */
    @Bean
    public RabbitTemplate rabbitTemplate(ConnectionFactory connectionFactory,
                                         MessageConverter jsonMessageConverter) {
        RabbitTemplate template = new RabbitTemplate(connectionFactory);
        template.setMessageConverter(jsonMessageConverter);
        return template;
    }
}
