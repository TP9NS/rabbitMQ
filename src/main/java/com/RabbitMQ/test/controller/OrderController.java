package com.RabbitMQ.test.controller;

import com.RabbitMQ.test.domain.OrderStatus;
import com.RabbitMQ.test.dto.*;
import com.RabbitMQ.test.service.OrderService;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.Parameter;
import io.swagger.v3.oas.annotations.responses.ApiResponse;
import io.swagger.v3.oas.annotations.tags.Tag;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.List;

@Slf4j
@RestController
@RequestMapping("/api/orders")
@RequiredArgsConstructor
@Tag(name = "Order API", description = "주문 생성 및 RabbitMQ 비동기 처리 테스트 API")
public class OrderController {

    private final OrderService orderService;

    // ───────────────────────────────────────────────────────────
    // 주문 생성
    // ───────────────────────────────────────────────────────────

    @PostMapping
    @Operation(
        summary = "단건 주문 생성",
        description = """
            주문을 생성하고 RabbitMQ 큐에 발행합니다.
            API는 즉시 QUEUED 상태로 응답하고, 실제 처리(이메일/재고/결제)는 컨슈머가 비동기로 처리합니다.
            - willFail=true: 의도적으로 실패시켜 DLQ 흐름 확인 가능
            """
    )
    @ApiResponse(responseCode = "201", description = "주문 생성 성공 (비동기 처리 진행 중)")
    public ResponseEntity<OrderResponse> createOrder(@RequestBody OrderCreateRequest request) {
        log.info("🌐 [API] POST /api/orders | product='{}' willFail={}", request.getProductName(), request.isWillFail());
        OrderResponse response = orderService.createOrder(request);
        return ResponseEntity.status(HttpStatus.CREATED).body(response);
    }

    @PostMapping("/bulk")
    @Operation(
        summary = "대량 주문 생성",
        description = """
            count개의 주문을 한 번에 생성합니다.
            failureRate% 확률로 willFail=true 주문을 섞어 DLQ 흐름을 한눈에 테스트할 수 있습니다.

            권장 테스트 시나리오:
            1. POST /bulk (count=10, failureRate=30)
            2. GET /api/orders 에서 상태 확인
            3. GET /status/FAILED 로 실패 주문 확인
            4. POST /dlq/retry 로 DLQ 재처리
            5. 다시 GET /status/COMPLETED 확인
            """
    )
    @ApiResponse(responseCode = "201", description = "대량 주문 생성 완료")
    public ResponseEntity<List<OrderResponse>> createBulkOrders(@RequestBody BulkOrderRequest request) {
        log.info("🌐 [API] POST /api/orders/bulk | count={} failureRate={}%",
                request.getCount(), request.getFailureRate());
        List<OrderResponse> responses = orderService.createBulkOrders(request);
        return ResponseEntity.status(HttpStatus.CREATED).body(responses);
    }

    // ───────────────────────────────────────────────────────────
    // DLQ 재처리
    // ───────────────────────────────────────────────────────────

    @PostMapping("/dlq/retry")
    @Operation(
        summary = "DLQ 메시지 재처리",
        description = """
            order.dlq에 쌓인 실패 메시지를 메인 큐(order.queue)로 재발행합니다.
            - DLQ의 모든 메시지를 한 번에 꺼내 재발행 (willFail 플래그 자동 해제)
            - 재발행된 주문은 컨슈머가 다시 정상 처리
            - 먼저 RabbitMQ 관리 UI(http://localhost:15672)에서 DLQ 메시지 수를 확인하세요
            """
    )
    public ResponseEntity<DlqRetryResponse> retryFromDlq() {
        log.info("🌐 [API] POST /api/orders/dlq/retry");
        DlqRetryResponse response = orderService.retryFromDlq();
        return ResponseEntity.ok(response);
    }

    // ───────────────────────────────────────────────────────────
    // 조회
    // ───────────────────────────────────────────────────────────

    @GetMapping
    @Operation(
        summary = "전체 주문 조회",
        description = "모든 주문 목록 조회. 상태(PENDING→QUEUED→PROCESSING→COMPLETED/FAILED) 변화를 실시간으로 확인할 수 있습니다."
    )
    public ResponseEntity<List<OrderResponse>> getAllOrders() {
        return ResponseEntity.ok(orderService.getAllOrders());
    }

    @GetMapping("/{id}")
    @Operation(
        summary = "주문 단건 조회",
        description = "특정 주문 ID의 현재 상태를 조회합니다. 주문 직후 반복 조회하면 상태 변화를 확인할 수 있습니다."
    )
    public ResponseEntity<OrderResponse> getOrder(
            @Parameter(description = "주문 ID", example = "1") @PathVariable Long id) {
        return ResponseEntity.ok(orderService.getOrder(id));
    }

    @GetMapping("/status/{status}")
    @Operation(
        summary = "상태별 주문 조회",
        description = "특정 상태의 주문만 필터링합니다. PENDING / QUEUED / PROCESSING / COMPLETED / FAILED"
    )
    public ResponseEntity<List<OrderResponse>> getOrdersByStatus(
            @Parameter(description = "주문 상태", example = "FAILED") @PathVariable OrderStatus status) {
        return ResponseEntity.ok(orderService.getOrdersByStatus(status));
    }
}
