## 서론
이전에 [Redis 를 이용해서 선착순 쿠폰 발급 기능을 개선](https://github.com/hanwix2/e-commerce-service/wiki/Redis-%EA%B8%B0%EB%B0%98-%EB%B9%84%EB%8F%99%EA%B8%B0-%EC%8B%9C%EC%8A%A4%ED%85%9C-%EC%84%A4%EA%B3%84-(%EC%84%A0%EC%B0%A9%EC%88%9C-%EC%BF%A0%ED%8F%B0-%EB%B0%9C%EA%B8%89-%EA%B8%B0%EB%8A%A5))하였다.  
Redis 의 단일 스레드, 원자성 보장으로 단일 발급 경합에서 락 오버헤드 없이 동시성을 안전하게 처리할 수는 있었지만 높은 트래픽 상황에서 결국 쿠폰 데이터를 insert 하는 DB 단에서의 부하로 인해 장애가 발생할 수 있다는 문제가 여전히 존재하였다.  

이번에는 Kafka 기반의 Messaging 처리로 이 문제를 해결해 보려고 한다.

<br>

## 문제 상황 인지 (Redis 단독 처리의 한계)

### 문제점:
- Redis로 수량/중복을 원자적으로 제어할 수 있지만, API 경로에 DB 쓰기가 포함되어 피크 시 지연 증가 및 타임아웃 위험이 높다.
- 트래픽 급증 시 애플리케이션 스레드/DB 커넥션 풀이 병목이 되고, 발급 실패 시 복구 로직이 API 트랜잭션에 얽혀 복잡해진다.
- 순서/정확성 보장을 위해 Redis 스크립트를 강화할수록 로직 복잡도가 증가하며, 장애 전파 범위가 넓다.

### 개선 방향:
- Redis로 수량/중복을 원자적으로 제어하되, 실제 발급(UserCoupon insert)은 Kafka Consumer가 비동기로 처리하여 스파이크 부하를 흡수한다.

<br>

## As is
```mermaid
sequenceDiagram
    participant C as Client
    participant A as API
    participant R as Redis
    participant DB as DB

    C->>A: 쿠폰 발급 요청
    A->>R: 중복 여부 확인/등록 (SADD)
    A->>R: 잔여 수량 확인/차감 (DECR)
    A->>A: User, Coupon 유효성 검증
    A->>DB: UserCoupon INSERT
    DB-->>A: 결과
    A-->>C: 완료 응답
    Note over A,R: 예외 시 Redis 데이터 복구(수량 롤백/중복 플래그 해제)
```

<br>

## To be
### 요청/응답
```mermaid
sequenceDiagram
    participant C as Client
    participant A as API
    participant R as Redis
    participant K as Kafka

    C->>A: 쿠폰 발급 요청
    A->>R: 중복 여부 확인/등록 (SADD)
    A->>R: 잔여 수량 확인/차감 (DECR)
    A->>A: User, Coupon 유효성 검증
    A->>K: 쿠폰 발급 메시지 발행 (coupon.issue.request)
    A-->>C: 유저·쿠폰 정보 응답(접수 완료)
    Note over A,R: 예외 시 Redis 데이터 복구
```

### 비동기 발급/복구
```mermaid
sequenceDiagram
    participant K as Kafka
    participant C1 as Coupon Consumer
    participant R as Redis
    participant DB as DB

    K-->>C1: coupon.issue.request 소비
    C1->>DB: UserCoupon INSERT
    alt 발급 실패
        C1->>K: coupon.issue.rollback 이벤트 발행
        K-->>C1: coupon.issue.rollback 소비
        C1->>R: Redis 복구(수량 롤백/중복 플래그 해제)
    end
```