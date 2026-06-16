package com.RabbitMQ.test.dto;

import io.swagger.v3.oas.annotations.media.Schema;
import lombok.Data;

@Data
@Schema(description = "대량 주문 생성 요청")
public class BulkOrderRequest {

    @Schema(description = "생성할 주문 수", example = "10", defaultValue = "10")
    private int count = 10;

    /**
     * 실패 확률 (0~100)
     * - 30이면 약 30%의 주문이 의도적으로 실패하여 DLQ로 이동
     * - 0이면 모든 주문 정상 처리
     */
    @Schema(description = "실패 시뮬레이션 비율 (0~100%)", example = "30", defaultValue = "30")
    private int failureRate = 30;
}
