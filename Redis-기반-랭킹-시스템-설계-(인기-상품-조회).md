> 대량 데이터 처리와 트래픽을 대비해 Redis 를 이용한 랭킹 시스템 (인기 상품 조회) 설계

<br>

## 목차
- [서론](#서론)
- [설계](#설계)
    - [개요](#개요)
    - [상세 구현](#상세_구현)
    - [TTL (Time To Live)](#TTL_Time_To_Live)
- [정리 및 추가 고려사항](#정리_및_추가_고려사항)
---

<br>

## 서론
최근 3일간 가장 많이 팔린 상위 5개 상품을 조회하는 인기 상품 랭킹 기능을 Redis를 이용해 고도화 하였다.  
대량의 데이터 처리를 대비해 기존에 캐싱을 적용하여 성능 개선을 하였지만 근본적으로 RDB 기반 집계 시스템은 쿼리 성능 저하와 DB 부하 문제가 발생할 수 있다.  
이에 따라 Redis의 여러 데이터 구조를 활용하여 인기 상품 데이터를 효과적으로 제공하고자 하였다.

<br>

## 설계
### 개요
인기 상품은 특정 기간 내 판매량이 가장 많은 상품을 나열하여 상위 N개로 가져 올 수 있다. 이는 데이터 저장 시점에 정렬하는 Sorted Set 을 활용할 수 있다.  
그리고 정책적으로 캐싱을 적용하기 위해 인기 상품은 실시간으로 변하는 값이 아닌 조회 날을 기준으로 전날부터 이전의 3일간 판매량을 기준으로 집계한다.  

따라서 날짜 별 판매된 상품 수를 집계하는 Sorted Set 을 두고 (Sliding Window 방식) 조회하는 시점에 지정 날짜들의 Sorted Set 을 합산하여 상위 N개 상품 id 를 추출하도록 처리하였다.

<br>

### 상세 구현
1. 주문이 완료되면 오늘 날짜에 해당하는 주문 완료된 상품의 판매 수 집계 sorted set(key: `PURCHASED_PRODUCT_COUNT_OF_DATE + currentDate`) 에 카운트를 증가

```kotlin
private val redisTemplate: RedisTemplate<String, String>

fun addOrderedProduct(currentDate: String, productId: Long, quantity: Int) {
    val key = KeyName.PURCHASED_PRODUCT_COUNT_OF_DATE + currentDate
    val duration = Duration.ofDays(TimeToLive.PURCHASED_PRODUCT_COUNT_OF_DATE)

    redisTemplate.opsForZSet()
        .incrementScore(key, productId.toString(), quantity.toDouble())
    redisTemplate.expire(key, duration)
}
```

2. 스케줄러로 매일 01시에 최근 M일간의 상품 판매 수를 합산한 sorted set (key: `AGGREGATED_PURCHASED_PRODUCT_COUNT`) 생성 & 상위 N개의 상품 id 를 캐싱 (`CacheName.PRODUCTS` / `CacheKey.TOP_N_PRODUCTS`)
```kotlin
@Scheduled(cron = "0 0 1 * * *")
fun refreshPopularProductsCache() {
    productOrderRankService.addUnionOrderCount(Constant.POPULAR_PRODUCT_SCAN_DAY_RANGE)
    val topNProductIds = productOrderRankService.getTopNProductsFromUnion(Constant.POPULAR_PRODUCT_LIMIT)

    redisCacheManager.getCache(CacheName.PRODUCTS)?.put(CacheKey.TOP_N_PRODUCTS, topNProductIds)
}

// ------------------------------------------------------------------------------------------------------------
// 합산 sorted set 생성 로직
private val stringRedisTemplate: StringRedisTemplate

fun saveAggregatedOrderedProductCount(currentDate: LocalDate, numberOfDays: Long) {
    val orderedProductKeys = (0 until numberOfDays).map {
        KeyName.PURCHASED_PRODUCT_COUNT_OF_DATE + currentDate.minusDays(it).format(DateTimeFormatter.BASIC_ISO_DATE)
    }

    val key = KeyName.AGGREGATED_PURCHASED_PRODUCT_COUNT

    stringRedisTemplate.execute { connection ->
        val keysByte = orderedProductKeys.map { it.toByteArray() }.toTypedArray()

        connection.zSetCommands().zUnionStore(key.toByteArray(), *keysByte)
        connection.keyCommands().expire(key.toByteArray(), TimeToLive.AGGREGATED_PURCHASED_PRODUCT_COUNT * 60 * 60)
        null
    }
}

// ------------------------------------------------------------------------------------------------------------
// 상위 N개의 상품 조회 로직
private val redisTemplate: RedisTemplate<String, String>

fun getTopNProducts(size: Int): List<Long> {
    return redisTemplate.opsForZSet()
        .reverseRange(KeyName.AGGREGATED_PURCHASED_PRODUCT_COUNT, 0, (size - 1).toLong())
        ?.map { it.toLong() }
        ?: emptyList()
}

```
3. 인기 상품 조회 시 캐싱된 상위 5개의 상품 id 를 기반으로 데이터 조회

<br>

### TTL (Time To Live)
- 날짜 별 주문 상품 수: 4 days
- 3일간의 합산된 주문 상품 수: 2 days
- 인기 상품 ID 리스트: 2 days

기본적으로 날짜 별 주문 상품 수 데이터는 합산을 위해 최소 3일, 합산된 주문 상품 수와 캐싱된 상품 ID는 당일 조회를 위해 최소 1일의 TTL이 필요하다.
thundering herd 문제를 대비하고 또다른 장애 상황이나 데이터 확인 등의 이슈에 대응하고 확장성을 위해 유연하게 하루의 여유 시간을 추가 적용하였다. 데이터는 스케줄러로 인해 매일 01시에 update 되기 때문에 이외의 추가적인 캐시 만료 정책을 두진 않았다.

<br>

## 정리 및 추가 고려사항
이번 작업에서 조회 시점의 성능은 크게 고려하지 않았다. 이전에 캐싱 적용으로 이미 데이터 캐싱이 적용된 시점에 압도적인 성능 향상을 보여줬기 때문이다. 대신 이전에 쿼리 방식으로 인기 상품을 추출한 것을 주문 완료와 동시에 상품을 정렬하고 Redis 를 이용한 빠른 집계로 변경한 것이 성능의 큰 향상을 가져왔다. 하지만 아래와 같은 추후 고려사항이 존재한다.
- 스케줄러 의존도가 높다.
- Redis 기반 동작으로 인해 관리 포인트가 증가했다.
- Redis 서버 장애 시 관련 기능이 동작하지 않는다.

이벤트 기반 처리, Redis Cluster 도입, 백업 전략 등을 고려하여 보다 안정적인 서비스를 제공할 수 있을 듯 하다.