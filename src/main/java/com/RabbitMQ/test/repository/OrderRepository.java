package com.RabbitMQ.test.repository;

import com.RabbitMQ.test.domain.Order;
import com.RabbitMQ.test.domain.OrderStatus;
import org.springframework.data.jpa.repository.JpaRepository;

import java.util.List;

public interface OrderRepository extends JpaRepository<Order, Long> {
    List<Order> findByStatus(OrderStatus status);
}
