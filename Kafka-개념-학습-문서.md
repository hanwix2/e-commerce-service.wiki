## 📍Kafka 란?
- Kafka는 대용량 데이터를 실시간으로 처리하고 전송하기 위한 분산 메시징 및 이벤트 스트리밍 플랫폼이다.
- 실시간 로그 집계, 이벤트 스트리밍 처리, 데이터 파이프라인 구성에 최적화되어 있다.
- 기존 메시지 큐와 달리 메시지를 소비해도 삭제하지 않고 일정 기간 저장하여 여러 소비자가 독립적으로 데이터를 읽을 수 있다.
- Publish-Subscribe 모델을 기반으로 하며, Producer가 Topic에 데이터를 발행하고 Consumer가 이 토픽을 구독하여 데이터를 처리한다.

<br>

## 📍내부 구성요소 및 동작 원리

### 주요 구성요소

| 구성요소 | 설명 |
| -- | -- |
| Producer | 데이터를 생성하여 특정 Topic 내 파티션에 메시지를 발행하는 역할 |
| Consumer | 토픽에서 메시지를 구독하고 처리하는 역할. Consumer 그룹을 통해 병렬 처리 가능 |
| Broker | Kafka 서버 단위, 여러 Broker가 클러스터를 형성하여 데이터 저장과 전송을 수행 |
| Topic | 메시지를 카테고리별로 구분하는 논리적 단위 |
| Partition | Topic은 여러 개의 Partition으로 나뉘며 파티션별로 데이터가 순차적으로 저장됨. 분산과 확장성 제공 |
| Offset | 각 메시지의 고유한 위치 정보로, Consumer가 마지막으로 읽은 메시지를 추적하는 데 사용 |
| Leader/Follower | 각 Partition은 Leader가 읽기/쓰기 작업을 담당하고, Follower는 데이터를 복제하여 고가용성 지원 |

<br>

### 동작 원리
- Producer는 메시지를 특정 Topic의 Partition에 발행한다. Partition 선정은 Key 기반 해싱 또는 Round-Robin으로 수행된다.
- Broker들은 메시지를 저장하고 각 Partition별로 Leader가 있고 팔로워들이 복제본을 유지한다.
- Consumer는 토픽을 구독하고 각 Consumer는 하나 이상의 Partition을 할당받아 데이터를 병렬 처리한다.
- 메시지는 Offset으로 추적되어 Consumer는 어떤 메시지를 읽었는지 기록한다.

<br>

**<Producer, Broker, Consumer 간 데이터 흐름 시퀀스 다이어그램>**
```mermaid
sequenceDiagram
    Producer->>Broker(Leader): 메시지 발행 (Topic, Partition)
    Broker(Leader)->>Broker(Follower): 메시지 복제
    Consumer->>Broker(Leader): 메시지 요청 (Offset 기준)
    Broker(Leader)-->>Consumer: 메시지 전송
```

<br>

### Producer, Partition, Consumer 수에 따른 데이터 흐름 이해

| 요소 | 역할 및 영향 |
| -- | -- |
| Producer 수 | Producer 수가 많으면 메시지 유입량이 증가하며 Partition 부하 분산이 중요 |
| Partition 수 | Partition이 많을수록 데이터 병렬처리가 가능해져 처리량과 확장성이 증가 |
| Consumer 수 | Consumer 그룹이 많아지면 각 파티션을 여러 Consumer가 나누어 처리, 처리 병렬화 가능 |

- Producer가 발행하는 메시지는 Partition 키를 기준으로 분배되며, Key가 없으면 Round-Robin 방식 분배된다.
- Partition 수보다 Consumer 그룹 수가 많으면 일부 Consumer는 메시지를 할당받지 못할 수 있다.
- 파티션 개수를 늘리면 병렬 소비가 가능해지지만, 너무 많으면 Broker 관리 오버헤드 증가할 수 있다.
- Consumer는 Offset 관리로 자신이 읽은 메시지를 추적하므로 메시지 중복 처리나 누락에 주의가 필요하다.

<br>

**<Partition의 메시지 발행 & Consumer 그룹의 데이터 소비 구조>**
```mermaid
graph LR
    subgraph Producer
        P1[Producer 1]
        P2[Producer 2]
    end
    subgraph Topic
        T[Topic]
        Ptn1[Partition 1]
        Ptn2[Partition 2]
        Ptn3[Partition 3]
    end
    subgraph Consumer_Group
        CG1[Consumer 1]
        CG2[Consumer 2]
        CG3[Consumer 3]
    end
    P1 --> Ptn1
    P1 --> Ptn2
    P2 --> Ptn2
    P2 --> Ptn3
    Ptn1 --> CG1
    Ptn2 --> CG2
    Ptn3 --> CG3
```

<br>

## 📍Kafka 적용
### 사용처
- 실시간 로그 수집 및 분석 (예: 웹서비스 접속 로그, 서버 로그)
- 이벤트 스트리밍 처리 (금융 거래, 센서 데이터 스트림, IoT 디바이스)
- 대용량 데이터 파이프라인 구성 (데이터베이스 변경 데이터 캡처, 실시간 ETL)
- 분산 데이터 연동 및 시스템 간 메시징

### 사용 이유
- 높은 처리량과 낮은 지연 시간 보장
- 분산 구조로 높은 확장성 및 내결함성 제공
- 메시지의 지속적 저장으로 다중 Consumer가 독립적 데이터 처리 가능
- Publisher-Subscriber 패턴 지원으로 유연한 아키텍처 설계
- 복잡한 데이터 파이프라인과 이벤트 기반 아키텍처를 효과적으로 지원

