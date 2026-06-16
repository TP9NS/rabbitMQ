package com.RabbitMQ.test.domain;

public enum OrderStatus {
    PENDING,     // 주문 접수 (RabbitMQ 큐 발행 전)
    QUEUED,      // RabbitMQ 큐에 발행됨
    PROCESSING,  // 컨슈머가 처리 중
    COMPLETED,   // 처리 완료
    FAILED       // 처리 실패
}
