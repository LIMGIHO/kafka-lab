# kafka-lab

Spring Boot(4.2)와 Apache Kafka(4.1.2)로 Kafka의 핵심 동작을 직접 실험하고 눈으로 확인하는 실습 저장소입니다.

## Part 1. 이미 발행한 이벤트를 새 컨슈머 그룹이 독립적으로 읽기

> **"알림과 통계가 각각 할 일이 생기면 BullMQ에 큐를 하나 더 만들면 되는데, 왜 Kafka를 쓸까?"**

이 실습에서는 포워딩 시스템에서 화물 도착 이벤트 3건(`evt-001` ~ `evt-003`)을 `cargo.events` 토픽에 한 번만 발행한 뒤, **발행 쪽 코드를 전혀 건드리지 않고** 뒤늦게 추가된 통계 컨슈머 그룹(`cargo-stats`)이 과거 이벤트 3건을 처음부터 독립적으로 읽어가는 과정을 확인합니다.

---

## 방법 1. Kafka UI로 눈으로 직접 확인하기 (추천)

`docker compose`로 Apache Kafka 4.1.2와 **Kafka UI**를 띄우고, API를 순서대로 호출하면서 브라우저(`http://localhost:8080`)에서 토픽과 컨슈머 그룹 오프셋 변화를 직접 볼 수 있습니다.

### 1) Kafka + Kafka UI 실행

```bash
docker compose up -d
```

잠시 후 브라우저에서 **Kafka UI**에 접속합니다:
👉 `http://localhost:8080`

### 2) Spring Boot 앱 실행

```bash
./gradlew bootRun
```

> Spring Boot 앱은 `8081` 포트에서 실행됩니다. (Kafka UI가 `8080` 포트 사용)

### 3) Step 1 — 화물 도착 이벤트 3건 발행 (기존 알림 그룹만 동작)

```bash
curl -X POST http://localhost:8081/part1/publish
```

**Kafka UI(`http://localhost:8080`)에서 확인할 포인트:**
1. **Topics → `cargo.events` → Messages**
   - `offset 0` (`evt-001`), `offset 1` (`evt-002`), `offset 2` (`evt-003`)가 순서대로 쌓여 있는 것을 확인할 수 있습니다.
2. **Consumers**
   - `cargo-notify` 그룹만 존재하며, 3건을 모두 소비해 커밋 오프셋이 **`3`**(Lag `0`)으로 표시됩니다.
   - `cargo-stats` 그룹은 아직 기동하지 않아 목록에 없습니다.

### 4) Step 2 — 발행 쪽 수정 없이, 새 통계 그룹 뒤늦게 합류

새 이벤트를 발행하지 않고 `cargo-stats` 컨슈머 그룹만 기동합니다.

```bash
curl -X POST http://localhost:8081/part1/stats/start
```

**Kafka UI(`http://localhost:8080`)에서 확인할 포인트:**
1. **Consumers 탭 새로고침**
   - `cargo-stats` 그룹이 새로 나타나고, `auto-offset-reset=earliest` 설정으로 토픽의 `offset 0 ~ 2`를 처음부터 읽어 커밋 오프셋 **`3`**에 도달합니다.
   - 기존 `cargo-notify` 그룹의 오프셋은 영향을 받지 않고 그대로 **`3`**을 유지합니다.
2. **Topics → `cargo.events` → Messages**
   - 두 그룹이 모두 소비를 마쳤지만, 메시지가 사라지지 않고 보존 기간(기본 7일) 동안 로그에 그대로 남아 있는 것을 볼 수 있습니다.

### 5) 앱 내부 소비 상태 확인

```bash
curl http://localhost:8081/part1/status
```

### 6) 종료 및 정리

```bash
docker compose down -v
```

---

## 방법 2. 통합 테스트로 한 번에 자동 검증하기

Docker가 실행 중이라면 별도 컨테이너를 띄우지 않아도 Testcontainers(`apache/kafka:4.1.2`)로 위 시나리오 전체를 10초 안에 자동 검증할 수 있습니다.

```bash
./gradlew test
```

실행 결과:

```text
=========================================================================
 [Part 1 실험 결과] 발행 쪽 수정 없이 새 컨슈머 그룹이 과거 이벤트 읽기
=========================================================================

 [1단계] 화물 도착 이벤트 3건 발행 -> cargo.events 토픽 적재 (Append-only)
   ┌──────────────┬──────────────┬──────────────┐
   │ offset 0     │ offset 1     │ offset 2     │
   │ evt-001      │ evt-002      │ evt-003      │
   │ C-101 도착    │ C-102 도착    │ C-103 도착    │
   └──────────────┴──────────────┴──────────────┘

 [2단계] 기존 알림 그룹(cargo-notify) 소비 완료
   ▶ cargo-notify : 0 -> 1 -> 2 소비 완료 (커밋 오프셋: 3)
   ▶ cargo-stats  : 아직 생성 전

 [3단계] 새 이벤트 발행 없이, 통계 그룹(cargo-stats) 뒤늦게 기동
   ▶ cargo-stats  : 0 -> 1 -> 2 처음부터 소비 (집계: 3건, 커밋 오프셋: 3)
   ▶ cargo-notify : 기존 오프셋 영향 없음 (커밋 오프셋: 3 유지)

 | 그룹           | 새 그룹 띄우기 전        | 새 그룹 띄운 후          |
 |----------------|--------------------------|--------------------------|
 | cargo-notify   | 3건 소비, 오프셋 3       | 3건 유지, 오프셋 3       |
 | cargo-stats    | 아직 생성 전             | 3건 소비, 오프셋 3       |
=========================================================================
```

---

## 프로젝트 구조

```text
src/main/java/com/example/kafkalab/
├── part1/
│   ├── CargoArrivedEvent.java       # 화물 도착 이벤트 (eventId, type, cargoId, occurredAt)
│   ├── CargoKafkaConfig.java        # cargo.events 토픽(1 partition) 및 그룹 상수
│   ├── CargoEventProducer.java      # 토픽에 이벤트를 1회 발행
│   ├── CargoNotifyConsumer.java     # 기존 알림 컨슈머 그룹 (cargo-notify)
│   ├── CargoStatsConsumer.java      # 뒤늦게 합류하는 통계 컨슈머 그룹 (cargo-stats, autoStartup=false)
│   └── Part1DemoController.java     # Part 1 Kafka UI 데모 API
└── part2/
    ├── Part2KafkaConfig.java        # cargo.events.part2 토픽 및 그룹 상수
    ├── CargoDailyStatService.java   # PostgreSQL 통계 DB (방어 없는 집계 vs eventId 멱등 집계)
    ├── Part2StatsConsumer.java      # Part 2 데모 컨슈머 (cargo-stats-part2)
    └── Part2DemoController.java     # Part 2 Lag(2 -> 0) 재시작 체험 API
└── part3/
    ├── Part3KafkaConfig.java        # 파티션 1개(single) vs 3개(multi) 토픽 설정
    ├── Part3PartitionConsumers.java # concurrency=2 컨슈머 비교 리스너
    └── Part3DemoController.java     # Part 3 Kafka UI 데모 API
└── part4/
    ├── TransientExternalException.java     # 일시 장애 예외 (재시도 대상)
    ├── PermanentInvalidEventException.java # 영구 오류 예외 (exclude -> DLT 직행)
    ├── Part4KafkaConfig.java               # Blocking(DefaultErrorHandler) vs Non-blocking 토픽 설정
    ├── Part4RetryConsumers.java            # @RetryableTopic(SINGLE_TOPIC) + @DltHandler 비교 컨슈머
    └── Part4DemoController.java            # Part 4 Kafka UI 데모 API (publish / status / reset)
└── part5/
    ├── Part5KafkaConfig.java               # cargo.events.part5 토픽 설정
    ├── OutboxEventRow.java                 # outbox_events 조회 레코드
    ├── Part5CargoService.java              # Dual Write 두 사례 및 Transactional Outbox 저장 서비스
    ├── Part5OutboxRelay.java               # 단일 인스턴스 Polling 릴레이 (발행 확인 + 같은 cargoId 순서 보류)
    └── Part5DemoController.java            # Part 5 Kafka UI 데모 API (arrive-outbox / relay / status / reset)

src/test/java/com/example/kafkalab/
├── part1/NewConsumerGroupReplayTest.java  # Part 1 통합 테스트
├── part2/Part2OffsetCommitTest.java       # Part 2 통합 테스트
├── part3/Part3PartitionAndKeyTest.java    # Part 3 통합 테스트
├── part4/Part4RetryAndDltTest.java        # Part 4 통합 테스트
└── part5/Part5OutboxTest.java             # Part 5 Dual Write + Outbox + 크래시 중복 + 순서 보류 통합 테스트
```

---

## Part 2. 같은 그룹 재시작 이어 읽기 · 크래시 중복과 `eventId` 멱등성

> **"어제 다 읽은 건데 왜 또 읽지? Kafka 오프셋 커밋의 함정"**

### 방법 1. Kafka UI로 `Lag: 2 → 0` 재시작 복구 직접 보기

```bash
docker compose up -d
./gradlew bootRun
```

1. **초기 3건 발행** (`evt-001`~`evt-003` 소비 → 오프셋 `3`, `Lag: 0`, 통계 DB `3건`)
   ```bash
   curl -X POST http://localhost:8081/part2/publish-initial
   ```
2. **통계 컨슈머 잠시 중단**
   ```bash
   curl -X POST http://localhost:8081/part2/stop
   ```
3. **중단 중 2건 추가 발행** → Kafka UI(`http://localhost:8080`) **Consumers** 탭에서 `cargo-stats-part2`의 **`Current Offset: 3`, `Lag: 2`** 확인
   ```bash
   curl -X POST http://localhost:8081/part2/publish-more
   ```
4. **같은 그룹 재시작** → Kafka UI 새로고침 시 **`Current Offset: 5`, `Lag: 0`** 확인 (`0`으로 안 돌아가고 `3`, `4`번만 이어 읽음)
   ```bash
   curl -X POST http://localhost:8081/part2/start
   curl http://localhost:8081/part2/status
   ```

### 방법 2. 통합 테스트로 재시작 + 크래시 중복(`+2`) vs 멱등성(`+1`) 한 번에 검증

```bash
./gradlew test
```

Testcontainers(Apache Kafka 4.1.2 + PostgreSQL 17)로 아래 두 실험을 자동 검증합니다.
1. **정상 재시작**: `earliest` 설정 유지 상태에서도 커밋 오프셋 `3`부터 `evt-004`, `evt-005` 2건만 이어 읽기 (`Lag: 2 → 0`, 통계 DB `3 → 5건`)
2. **크래시 중복 vs 멱등성**: DB 저장 직후 오프셋 커밋 전 크래시 시 `evt-004`가 2회 수신되며, 방어 없는 집계(`applyNaive`)는 **`+2`**, `eventId` 멱등성(`applyIdempotent`)은 **`+1`**임을 PostgreSQL에서 직접 검증

---

## Part 3. 파티션 1개 + 컨슈머 2대(1대 유휴) · 파티션 확장과 Key 매핑 변화

> **"서버를 두 대로 늘렸는데 왜 한 대는 놀고 있을까?"**

### 방법 1. Kafka UI로 파티션 1개 vs 3개 분배 직접 보기

```bash
docker compose up -d
./gradlew bootRun
```

1. **파티션 1개 토픽에 6건 발행** → `cargo-stats-part3-single` 컨슈머 2대 중 1대만 6건 전부 처리
   ```bash
   curl -X POST http://localhost:8081/part3/publish-single
   ```
2. **파티션 3개 토픽에 6건 발행** → `cargo-stats-part3-multi` 컨슈머 2대가 파티션을 나눠 병렬 처리
   ```bash
   curl -X POST http://localhost:8081/part3/publish-multi
   curl http://localhost:8081/part3/status
   ```
   Kafka UI(`http://localhost:8080`) **Consumers** 탭에서 두 그룹의 멤버별 할당 파티션 수를 비교해 볼 수 있습니다.

### 방법 2. 통합 테스트로 파티션 1→3 확장 및 Key 매핑 변화 한 번에 검증

```bash
./gradlew test
```

- **실험 1**: 파티션 1개 + 컨슈머 2대 → 할당 파티션 수 `1` vs `0`, 소비 건수 `6` vs `0` 검증
- **실험 2**: 파티션 1 → 3 확장 후 `C-101`~`C-106` 재발행 시 `C-102`·`C-105` 등 일부 Key의 대상 파티션이 `Partition 0`에서 `Partition 1·2`로 바뀌고, 컨슈머 2대가 `2개(8건)` / `1개(4건)`으로 병렬 소비하는 것을 실측 검증

---

## Part 4. Blocking Retry vs Non-blocking Retry Topic · DLT 격리

> **"불량 이벤트 1건이 실패하면, 같은 파티션의 정상 화물도 멈출까?"**

### 방법 1. Kafka UI로 `-retry` · `-dlt` 토픽과 처리 순서 직접 보기

```bash
docker compose up -d
./gradlew bootRun
```

1. **Blocking Retry 발행** (`evt-001`, `evt-002(2회 실패 후 성공)`, `evt-003`)
   ```bash
   curl -X POST http://localhost:8081/part4/publish-blocking
   ```
2. **Non-blocking `@RetryableTopic` 발행** (`evt-001`, `evt-002`, `evt-003`, `evt-poison(영구 오류)`)
   ```bash
   curl -X POST http://localhost:8081/part4/publish-nonblocking
   # 백오프 재시도 완료(약 1~2초) 후 결과 확인
   curl http://localhost:8081/part4/status
   # 다시 테스트하려면 상태 초기화
   curl -X POST http://localhost:8081/part4/reset
   ```
   Kafka UI(`http://localhost:8080`) **Topics** 탭에서 자동 생성된 `cargo.events.part4.nonblocking-retry`와 `cargo.events.part4.nonblocking-dlt` 토픽을 직접 볼 수 있습니다.

### 방법 2. 통합 테스트로 한 번에 검증

```bash
./gradlew test
```

- **실험 1**: Blocking Retry는 `evt-001 → evt-002 → evt-003`, Non-blocking `@RetryableTopic(SINGLE_TOPIC)`은 `evt-001 → evt-003 → evt-002` 순으로 `evt-003`이 대기 없이 먼저 처리됨을 검증
- **실험 2**: 필수 `cargoId`가 누락된 독약 메시지(`evt-poison`)가 Retry Topic을 거치지 않고 1회 시도 만에 `-dlt`로 즉시 격리됨을 검증

---

## Part 5. Dual Write · Transactional Outbox · Polling 릴레이

> **"DB 저장은 성공했는데, 왜 알림이 안 갔을까?"**

### 방법 1. Kafka UI로 Outbox 저장(`PENDING`) → 릴레이 발행(`PUBLISHED`) 직접 보기

```bash
docker compose up -d
./gradlew bootRun
```

1. **단일 DB 트랜잭션으로 화물 도착 + Outbox(`PENDING`) 저장**
   ```bash
   curl -X POST http://localhost:8081/part5/arrive-outbox
   curl http://localhost:8081/part5/status
   ```
2. **Polling 릴레이 1회 실행** → Kafka UI(`http://localhost:8080`) `cargo.events.part5` 토픽 적재 및 `PUBLISHED` 전환 확인
   ```bash
   curl -X POST http://localhost:8081/part5/relay
   curl http://localhost:8081/part5/status
   # 다시 테스트하려면 초기화
   curl -X POST http://localhost:8081/part5/reset
   ```

### 방법 2. 통합 테스트로 4가지 시나리오 한 번에 검증

```bash
./gradlew test
```

- **Dual Write 두 사례**: DB 커밋 후 발행 전 크래시(`ARRIVED` / 토픽 0건)와 `@Transactional` 내 발행 후 DB 롤백(DB 없음 / 토픽 1건) 재현
- **아웃박스 원자성·릴레이 복구**: 롤백 시 `outbox_events` 0건, 발행 실패 시 `PENDING` 유지 후 다음 회차에 `PUBLISHED` 복구
- **발행 후 갱신 전 크래시 중복**: `enable.idempotence` 기본값에서도 토픽에 같은 `eventId` 2건 적재 → 2편 `CargoDailyStatService.applyIdempotent()`로 통계 `+1` 유지 검증
- **같은 `cargoId` 순서 보류**: `CargoArrived` 발행 실패 시 후속 `CargoCleared` 보류 → 복구 후 `CargoArrived → CargoCleared` 순으로 기록됨을 검증 *(단일 릴레이 인스턴스 가정)*
