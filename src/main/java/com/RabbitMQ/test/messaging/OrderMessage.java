package com.RabbitMQ.test.messaging;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

/**
 * RabbitMQ 큐에 실어 보내는 주문 메시지 DTO
 * - JSON으로 직렬화되어 큐에 저장됨
 * - willFail: 컨슈머가 의도적으로 실패할지 여부 (DLQ 테스트용)
 */
@Data @NoArgsConstructor @AllArgsConstructor
public class OrderMessage {

    private Long   orderId;
    private String productName;
    private int    quantity;
    private double price;

    /**
     * 강제 실패 플래그
     * - true면 컨슈머가 예외를 던져 DLX → DLQ로 라우팅됨
     * - DLQ 재처리 시 false로 리셋하여 재발행
     */
    private boolean willFail;
}
