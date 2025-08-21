> 대량 데이터 처리와 트래픽을 대비해 Redis 를 이용한 랭킹 시스템 (인기 상품 조회) 설계

## 서론
최근 3일간 가장 많이 팔린 상위 5개 상품을 조회하는 인기 상품 랭킹 기능을 Redis를 이용해 고도화 하였다. 대량의 데이터 처리를 대비해 기존에 캐싱을 적용하여 성능 개선을 하였지만 근본적으로 RDB 기반 집계 시스템은 쿼리 성능 저하와 DB 부하 문제가 발생할 수 있다. 이에 따라 Redis의 여러 데이터 구조를 활용하여 인기 상품 데이터를 효과적으로 제공하고자 하였다.

## 설계
### 개요
인기 상품은 특정 기간 내 판매량이 가장 많은 상품을 나열하여 상위 N개로 가져 올 수 있다. 이는 데이터 저장 시점에 정렬하는 Sorted Set 을 활용할 수 있다.  
그리고 정책적으로 캐싱을 적용하기 위해 인기 상품은 실시간으로 변하는 값이 아닌 조회 날을 기준으로 전날부터 이전의 3일간 판매량을 기준으로 집계한다. 따라서 날짜 별 판매된 상품 수를 집계하는 Sorted Set 을 두고 조회하는 시점에 지정 날짜들의 Sorted Set 을 활용해 상위 N개 상품 id 를 가져오도록 처리하였다.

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

2. 스케줄러로 매일 01시에 최근 M일간의 상품 판매 수를 합산한 sorted set (key: `AGGREGATED_PURCHASED_PRODUCT_COUNT`) 생성 & 상위 N개의 상품 id 를 캐싱 (CacheName.PRODUCTS / CacheKey.TOP_N_PRODUCTS)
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




