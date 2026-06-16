package com.RabbitMQ.test.dto;

import com.RabbitMQ.test.domain.Order;
import com.RabbitMQ.test.domain.OrderStatus;
import io.swagger.v3.oas.annotations.media.Schema;
import lombok.Builder;
import lombok.Data;

import java.time.LocalDateTime;

@Data @Builder
@Schema(description = "주문 응답")
public class OrderResponse {

    @Schema(description = "주문 ID")
    private Long id;

    @Schema(description = "상품명")
    private String productName;

    @Schema(description = "수량")
    private int quantity;

    @Schema(description = "가격")
    private double price;

    @Schema(description = "주문 상태", example = "PENDING | QUEUED | PROCESSING | COMPLETED | FAILED")
    private OrderStatus status;

    @Schema(description = "처리 결과 메시지")
    private String resultMessage;

    @Schema(description = "주문 생성 시각")
    private LocalDateTime createdAt;

    @Schema(description = "처리 완료 시각")
    private LocalDateTime processedAt;

    public static OrderResponse from(Order order) {
        return OrderResponse.builder()
                .id(order.getId())
                .productName(order.getProductName())
                .quantity(order.getQuantity())
                .price(order.getPrice())
                .status(order.getStatus())
                .resultMessage(order.getResultMessage())
                .createdAt(order.getCreatedAt())
                .processedAt(order.getProcessedAt())
                .build();
    }
}
