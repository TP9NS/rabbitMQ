# RabbitMQ에 대해 알아보자

> **Producer와 Consumer 사이에서 메시지를 비동기로 중계하는 메시지 브로커**

---

## 목차

1. [RabbitMQ란?](#1-rabbitmq란)
2. [핵심 구성 요소](#2-핵심-구성-요소)
3. [메시지 흐름](#3-메시지-흐름)
4. [Exchange 4가지 타입](#4-exchange-4가지-타입)
5. [Queue 주요 옵션](#5-queue-주요-옵션)
6. [메시지 신뢰성 보장](#6-메시지-신뢰성-보장)
7. [DLX & DLQ](#7-dlx--dlq)
8. [실전 패턴](#8-실전-패턴)

---

## 1. RabbitMQ란?

RabbitMQ는 **AMQP 기반 오픈소스 메시지 브로커**다.  
Producer가 메시지를 발행하면 RabbitMQ가 이를 Queue에 보관하고, Consumer가 Queue에서 메시지를 가져가 처리한다.

즉, 서비스끼리 직접 호출하지 않고 **메시지 큐를 사이에 두어 비동기 처리**할 수 있게 해준다.

![](https://velog.velcdn.com/images/tp9ns/post/5374bc0a-ceb7-4a26-9597-4d8132c0511c/image.png)

### 왜 쓰는가?

| 상황 | 문제 | RabbitMQ의 역할 |
|---|---|---|
| 오래 걸리는 작업 | API 응답이 느려짐 | 작업을 Queue에 넣고 비동기 처리 |
| 트래픽 폭증 | Consumer가 한 번에 처리 못함 | Queue가 버퍼 역할 수행 |
| 서비스 장애 | 직접 호출 시 요청 실패 | 메시지를 보관하고 나중에 처리 |
| 1:N 이벤트 전달 | 여러 서비스에 각각 호출 필요 | Exchange로 여러 Queue에 분배 |

예를 들어 주문 API가 재고 차감, 결제, 알림까지 모두 동기로 처리하면 응답이 느려진다.  
RabbitMQ를 사용하면 주문 요청은 빠르게 접수하고, 후처리는 Consumer가 백그라운드에서 처리할 수 있다.

---

## 2. 핵심 구성 요소

```text
Producer → Exchange → Binding → Queue → Consumer
```

| 구성 요소 | 역할 |
|---|---|
| **Producer** | 메시지를 생성해서 Exchange에 발행 |
| **Exchange** | 메시지를 어떤 Queue로 보낼지 결정 |
| **Binding** | Exchange와 Queue를 연결하는 규칙 |
| **Routing Key** | Exchange가 라우팅할 때 참고하는 키 |
| **Queue** | 메시지가 실제로 쌓이는 공간 |
| **Consumer** | Queue에서 메시지를 꺼내 처리 |
| **ACK** | Consumer가 처리 성공을 RabbitMQ에 알림 |
| **NACK / Reject** | Consumer가 처리 실패를 RabbitMQ에 알림 |

중요한 점은 **Consumer는 Routing Key를 직접 받는 것이 아니라 Queue 이름을 구독한다**는 것이다.

```java
@RabbitListener(queues = "order.queue")
public void handleOrder(OrderMessage message) {
    // order.queue에 쌓인 메시지를 소비
}
```

Routing Key는 Producer가 메시지를 보낼 때 Exchange가 Queue를 고르는 데 사용된다.

---

## 3. 메시지 흐름

![](https://velog.velcdn.com/images/tp9ns/post/381a0c67-fb7e-4dba-a9db-8cb5cb00b1cd/image.png)


예를 들어 Direct Exchange에서 아래 설정이 있다면:

```java
@Bean
public Binding orderBinding(Queue orderQueue, DirectExchange orderExchange) {
    return BindingBuilder.bind(orderQueue)
            .to(orderExchange)
            .with("order.created");
}
```

의미는 다음과 같다.

```text
order.exchange로 들어온 메시지 중
routing key가 order.created인 메시지를
order.queue로 보내라
```

---

## 4. Exchange 4가지 타입

### 4-1. Direct Exchange

Routing Key가 **정확히 일치**하는 Queue로 메시지를 보낸다.

![](https://velog.velcdn.com/images/tp9ns/post/cbdf0e47-b0ef-4af2-aa89-b0ba48a1ab7c/image.png)


- 가장 단순하고 직관적
- `order.created`는 `order.created`에만 매칭
- `order.*` 같은 패턴 매칭은 불가능

---

### 4-2. Fanout Exchange

Routing Key를 무시하고, 연결된 모든 Queue로 메시지를 보낸다.

![](https://velog.velcdn.com/images/tp9ns/post/23a43e92-8f13-43a3-8d50-d71f33a1fe2e/image.png)


- 이벤트 브로드캐스트에 적합
- 주문 생성 이벤트를 알림, 로그, 통계 서비스가 모두 받아야 할 때 유용

---

### 4-3. Topic Exchange

Routing Key를 패턴으로 매칭한다.

| 패턴 | 의미 |
|---|---|
| `*` | 단어 1개 매칭 |
| `#` | 단어 0개 이상 매칭 |


![](https://velog.velcdn.com/images/tp9ns/post/31c0454d-8a67-4d33-b0d4-deb4c8804dd0/image.png)

```
위 예시에서 Producer가 order.payment.failed라는 Routing Key로 메시지를 발행하면:

order.created       → 정확히 다르므로 X
order.*             → order 뒤에 단어 1개만 가능하므로 X
order.payment.*     → order.payment 뒤에 단어 1개라서 O
order.#             → order로 시작하는 모든 단계라서 O
```

- MSA 이벤트 라우팅에 적합
- `도메인.이벤트.상태` 형태로 키를 설계하면 관리하기 좋다

---

### 4-4. Headers Exchange

Headers Exchange는 Routing Key를 보지 않고, 메시지의 Header 값을 기준으로 Queue를 선택한다.

예를 들어 Producer가 이런 헤더를 가진 메시지를 보낸다고 하자.

```json
{
  "format": "pdf",
  "type": "report",
  "priority": "high"
}
```
이때 Queue는 x-match 설정에 따라 매칭된다.

| x-match | 의미               |
| ------- | ---------------- |
| `all`   | 조건을 모두 만족해야 전달   |
| `any`   | 조건 중 하나만 만족해도 전달 |


![](https://velog.velcdn.com/images/tp9ns/post/a3a885ad-d6f9-4022-bbbd-a94122d9607b/image.png)

- 복합 조건 라우팅에 사용할 수 있음
- 실무에서는 Direct, Fanout, Topic보다 덜 자주 사용됨

---

## 5. Queue 주요 옵션

| 옵션 | 설명 |
|---|---|
| `durable` | RabbitMQ 재시작 후에도 Queue 유지 |
| `exclusive` | 선언한 연결에서만 사용, 연결 종료 시 삭제 |
| `autoDelete` | 마지막 Consumer가 사라지면 Queue 삭제 |
| `x-message-ttl` | 메시지 만료 시간 |
| `x-max-length` | Queue 최대 메시지 수 |
| `x-dead-letter-exchange` | 실패 메시지를 보낼 DLX 지정 |
| `x-dead-letter-routing-key` | DLX로 보낼 때 사용할 Routing Key |

예시:

```java
@Bean
public Queue orderQueue() {
    return QueueBuilder.durable("order.queue")
            .withArgument("x-dead-letter-exchange", "")
            .withArgument("x-dead-letter-routing-key", "order.dlq")
            .build();
}
```

위 설정은 `order.queue`에서 실패한 메시지를 기본 Exchange로 보내고, Routing Key `order.dlq`를 사용해 `order.dlq` Queue로 이동시키는 구조다.

---

## 6. 메시지 신뢰성 보장

RabbitMQ에서 메시지 유실을 줄이려면 세 가지를 함께 고려해야 한다.

### 6-1. Queue durable

Queue 자체가 RabbitMQ 재시작 후에도 유지되게 한다.

```java
QueueBuilder.durable("order.queue").build();
```

### 6-2. Message persistent

Queue만 durable이어도 메시지가 비영속이면 재시작 시 유실될 수 있다.  
운영 환경에서는 메시지도 persistent로 발행하는 것이 좋다.

### 6-3. Consumer ACK

Consumer가 메시지 처리를 성공한 뒤 ACK를 보내야 RabbitMQ가 메시지를 제거한다.

```text
처리 성공 → ACK → 메시지 삭제
처리 실패 → NACK / Reject → 재큐잉 또는 DLQ 이동
```

Spring AMQP에서는 `@RabbitListener` 메서드에서 예외를 다시 던지면 실패로 처리되어 DLQ 설정이 적용될 수 있다.

```java
try {
    orderService.processOrder(message.getOrderId());
} catch (Exception e) {
    throw e;
}
```

---

## 7. DLX & DLQ

**DLX(Dead Letter Exchange)** 는 실패한 메시지를 다시 라우팅하는 Exchange이고,  
**DLQ(Dead Letter Queue)** 는 실패한 메시지가 최종적으로 쌓이는 Queue다.

![](https://velog.velcdn.com/images/tp9ns/post/de4df41e-d7b3-40ac-a805-a956991a76c9/image.png)


### Dead Letter가 되는 대표 조건

| 조건 | 설명 |
|---|---|
| Consumer 실패 | `NACK` 또는 `Reject` 발생 |
| TTL 만료 | 메시지가 정해진 시간 안에 소비되지 않음 |
| Queue 길이 초과 | Queue 제한을 넘어서 메시지가 밀림 |

DLQ에 들어간 메시지는 RabbitMQ Management UI에서 확인할 수 있다.

```text
Queues → order.dlq → Get messages
```

재처리는 보통 DLQ 메시지를 꺼내 원래 Exchange와 Routing Key로 다시 발행하는 방식으로 한다.

```text
order.dlq
→ Retry API
→ order.exchange + order.created
→ order.queue
→ Consumer 재처리
```

단, 재고 부족처럼 재시도해도 해결되지 않는 실패는 무한 재시도하지 않고 `FAILED` 상태로 남기는 것이 좋다.

---

## 8. 실전 패턴

### 8-1. Work Queue

하나의 Queue를 여러 Consumer가 나눠서 처리하는 패턴이다.

![](https://velog.velcdn.com/images/tp9ns/post/5eb55cb5-90fe-44dd-9de1-3c0325e23334/image.png)


- 대량 작업 분산 처리에 적합
- `prefetchCount`를 조절하면 Consumer별 처리량을 제어할 수 있다

---

### 8-2. Pub/Sub

하나의 이벤트를 여러 Queue가 각각 받는 패턴이다.

![](https://velog.velcdn.com/images/tp9ns/post/ce55b95c-de1c-4ce4-aaea-d4e48e6b5078/image.png)


- 이벤트 기반 구조에 적합
- 각 Consumer가 독립적으로 처리 가능
- 단, 부분 실패가 생길 수 있어 상태 관리가 필요하다

---

## 마무리

RabbitMQ의 핵심은 다음 흐름이다.

```text
Producer → Exchange → Queue → Consumer
```

Producer는 Queue에 직접 넣는 것이 아니라 **Exchange에 메시지를 발행**한다.  
Exchange는 Binding과 Routing Key를 기준으로 Queue를 선택하고, Consumer는 Queue를 구독해 메시지를 처리한다.

실패한 메시지는 바로 버리지 않고 **DLX/DLQ로 분리**해 원인 분석과 재처리가 가능하게 만들 수 있다.

```text
성공: Consumer 처리 → ACK → 메시지 삭제
실패: Consumer 예외 → NACK / Reject → DLQ 보관
```

RabbitMQ는 단순한 큐가 아니라, Exchange와 Binding을 이용해 메시지 흐름을 유연하게 설계할 수 있는 메시지 브로커다.
