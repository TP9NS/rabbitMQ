package com.RabbitMQ.test.dto;

import io.swagger.v3.oas.annotations.media.Schema;
import lombok.Data;

@Data
@Schema(description = "주문 생성 요청")
public class OrderCreateRequest {

    @Schema(description = "상품명", example = "MacBook Pro 16인치")
    private String productName;

    @Schema(description = "수량", example = "2")
    private int quantity;

    @Schema(description = "가격 (원)", example = "3500000")
    private double price;

    /**
     * 강제 실패 여부 (DLQ 테스트용)
     * - true로 설정하면 컨슈머가 의도적으로 예외를 발생시켜 DLQ로 보냄
     */
    @Schema(description = "강제 실패 여부 - true 시 DLQ로 이동 (테스트용)", example = "false")
    private boolean willFail = false;
}
