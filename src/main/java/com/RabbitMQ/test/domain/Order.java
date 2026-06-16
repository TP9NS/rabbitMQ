package com.RabbitMQ.test.domain;

import jakarta.persistence.*;
import lombok.*;

import java.time.LocalDateTime;

@Entity
@Table(name = "orders")
@Getter @Setter @NoArgsConstructor @AllArgsConstructor @Builder
public class Order {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @Column(nullable = false)
    private String productName;

    @Column(nullable = false)
    private int quantity;

    @Column(nullable = false)
    private double price;

    /** 현재 처리 상태 (PENDING → QUEUED → PROCESSING → COMPLETED / FAILED) */
    @Enumerated(EnumType.STRING)
    @Column(nullable = false)
    private OrderStatus status;

    /**
     * 강제 실패 플래그 (테스트용)
     * - true: 컨슈머가 이 주문을 의도적으로 실패시켜 DLQ로 보냄
     * - DLQ 재처리 시 false로 리셋되어 정상 처리됨
     */
    @Column(nullable = false)
    private boolean willFail;

    /** 처리 결과 메시지 (성공/실패 사유) */
    private String resultMessage;

    /** 주문 생성 시각 - @PrePersist로 자동 설정 */
    @Column(nullable = false)
    private LocalDateTime createdAt;

    /** 처리 완료(또는 실패) 시각 */
    private LocalDateTime processedAt;

    @PrePersist
    public void prePersist() {
        this.createdAt = LocalDateTime.now();
    }
}
