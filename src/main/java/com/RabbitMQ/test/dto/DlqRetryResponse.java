package com.RabbitMQ.test.dto;

import io.swagger.v3.oas.annotations.media.Schema;
import lombok.AllArgsConstructor;
import lombok.Data;

@Data @AllArgsConstructor
@Schema(description = "DLQ 재처리 결과")
public class DlqRetryResponse {

    @Schema(description = "DLQ에서 꺼내 메인 큐로 재발행한 메시지 수")
    private int retriedCount;

    @Schema(description = "처리 결과 메시지")
    private String message;
}
