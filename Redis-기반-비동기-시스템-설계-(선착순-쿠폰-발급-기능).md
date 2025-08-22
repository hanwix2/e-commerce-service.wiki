> 대량 데이터 처리와 트래픽을 대비해 Redis 를 이용한 비동기 시스템 (선착순 쿠폰 발급 기능) 설계

<br>

## 목차
- [서론](#서론)
- [설계](#설계)
    - [개요](#개요)
    - [상세 구현](#상세-구현)
- [정리 및 추가 고려사항](#정리-및-추가-고려사항)
---

<br>

## 서론
서비스 규모가 커지고 사용자가 많아지게 그만큼 트래픽이 많아지고 한정된 자원에 접근하는 상황이 발생할 것이다. 대표적으로 '선착순 쿠폰 발급' 기능의 경우 동시성 및 성능 문제를 처리해야한다.  
기존에는 Optimistic Lock, Redis 분산락을 활용하여 동시성 문제를 처리했으나 성능적인 이슈는 여전히 존재한다. 이러한 문제를 개선하고자 Redis의 다양한 자료 구조와 단일 스레드 및 원자성 보장 특성을 활용한 구조를 설계하였다.

<br>

## 설계
### 개요
- 주요 요구사항
    - 쿠폰은 한번만 발급(1인 1매)
    - 선착순으로 수량 한정 제공
    - 높은 동시 요청 상황에서도 중복, 초과발급 없이 안정적으로 처리
- Redis 자료구조 활용
    - 중복 확인: 쿠폰을 이미 발급받은 사용자를 Redis Set에 저장하고, 발급 시 SADD 연산(이미 데이터가 존재하는 경우 무시)으로 발급 여부를 판단 
    - 수량 차감: 쿠폰 가용 수량은 Redis의 String 자료구조로 관리하며, DECR 연산은 원자적으로 실행되므로 별도 락 불필요
- 발급 처리 및 롤백
    - 쿠폰 발급 실패 시 롤백 처리 (쿠폰 수량 및 발급자 Set 원상복구)

<br>

### 상세 구현

[메인 로직]
```kotlin
fun issueCoupon(request: CouponIssueRequest): IssuedCouponResponse {

    if (couponIssueUserRepository.add(request.couponId, request.userId) == 0L) {
        throw BusinessException(ResponseStatus.COUPON_ALREADY_ISSUED)
    }

    val couponLeft = couponIssueCountRepository.decrement(request.couponId)

    try {
        val userCoupon = createUserCoupon(request.couponId, request.userId, couponLeft)

        return IssuedCouponResponse.from(userCoupon)
    } catch (e: BusinessException) {
        couponIssueUserRepository.delete(request.couponId, request.userId)
        couponIssueCountRepository.increment(request.couponId)
        throw BusinessException(e.status)
    }
}
```

<br>

1. 쿠폰을 발급한 유저 Set 데이터에서 사용자의 발급 여부 체크 (SADD 명령으로 쿠폰 발급 유저로 추가되었는지로 중복 여부 판단)
```kotlin
if (couponIssueUserRepository.add(request.couponId, request.userId) == 0L) {
    throw BusinessException(ResponseStatus.COUPON_ALREADY_ISSUED)
}

// ----------------------------------------------------------------------------------------------------

fun add(couponId: Long, userId: Long): Long {
    return redisTemplate.opsForSet()
        .add(KeyName.COUPON_ISSUED_USER + couponId, userId.toString()) ?: 0L
}
```

2. 사전에 등록된 쿠폰의 발급 가능 수량 String 데이터에서 수량 차감하면서 발급 가능 수량 확인 (DECR 명령으로 차감된 수량을 확인)
```kotlin
val couponLeft = couponIssueCountRepository.decrement(request.couponId)

// ----------------------------------------------------------------------------------------------------

if (couponLeft < 0) {
    throw BusinessException(ResponseStatus.COUPON_OUT_OF_STOCK)
}

// ----------------------------------------------------------------------------------------------------

fun decrement(couponId: Long): Long {
    return redisTemplate.opsForValue()
        .decrement(KeyName.COUPON_LEFT + couponId) ?: 0L
}
```

3. 쿠폰 발급 시도 (유저의 쿠폰 데이터 저장)
4. 쿠폰 발급에 실패할 시 Redis의 데이터 원상복구 (쿠폰 발급 유저 Set SREM / 쿠폰 수량 String INCR)

<br>

## 정리 및 추가 고려사항
Redis 단일 스레드, 원자성 보장으로 단일 발급 경합에서 락 오버헤드 없이 동시성이 안전하게 해결되는 것을 확인 할 수 있었다. 
하지만 이번 작업으로 인해 고려할 사항들이 있다. Redis 를 기반으로 쿠폰 발급이 동작하기 때문에 Redis 서버의 안정성과 고가용성을 위해 Cluster 를 도입해야 할 수 있다.

그리고 성능 테스트는 별도로 하지 않았다. 그 이유는 사실 Redis 만으로는 성능 향상을 크게 기대하기엔 어려운 부분이 있기 때문이다. Redis 로 한정된 자원의 점유가 동시성 문제 없이 아주 빠르게 처리된다고 하나, 쿠폰을 발급하는 로직에서 결국엔 DB 로의 쿼리가 발생한다. 그러면 많은 트래픽 상황에서는 쿼리가 아주 많이 발생함에 따라 DB로의 부하가 과중해지고 곧 장애로 이어질 수 있다. 

이것을 처리하기 위해선 메시징을 도입하여 비동기적으로 DB 쿼리를 수행하고 실패 시 재시도 또는 롤백을 시도하는 보상 트랜잭션이 필요할 것이다.  
추후 Kafka 메시지 큐 기반의 비동기 아키텍처로의 전환 후에 제대로된 성능 테스트를 수행해 볼 예정이다.
