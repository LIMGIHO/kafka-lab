# kafka-lab

Spring Boot와 Apache Kafka(4.1.2)로 Kafka의 핵심 동작을 직접 실험하고 검증하는 실습 저장소입니다.

## Part 1. 이미 발행한 이벤트를 새 컨슈머 그룹이 독립적으로 읽기

> **"알림과 통계가 각각 할 일이 생기면 BullMQ에 큐를 하나 더 만들면 되는데, 왜 Kafka를 쓸까?"**

포워딩 시스템에서 화물 도착 이벤트 3건(`evt-001` ~ `evt-003`)을 `cargo.events` 토픽에 한 번만 발행한 뒤, 다음 흐름을 통합 테스트로 검증합니다.

1. 기존 알림 그룹(`cargo-notify`)이 3건을 소비하고 커밋 오프셋 `3`에 도달한다.
2. **발행 쪽 코드를 건드리지 않고**, 뒤늦게 새 통계 그룹(`cargo-stats`, `auto-offset-reset=earliest`)을 기동한다.
3. `cargo-stats`가 토픽에 보관돼 있던 3건을 오프셋 `0`부터 독립적으로 읽어 집계(`3건`)한다.
4. Kafka `AdminClient`로 실제 커밋 오프셋을 조회해 두 그룹 모두 `3`임을 검증한다.

### 실행 방법

Docker가 실행 중인 환경에서 아래 명령어 한 줄로 바로 검증할 수 있습니다. (Testcontainers가 `apache/kafka:4.1.2` 컨테이너를 자동으로 띄우고 정리합니다.)

```bash
./gradlew test
```

### 예상 결과

```text
=========================================================================
 [Part 1 실험 결과] 새 컨슈머 그룹(cargo-stats) 추가 전/후 커밋 오프셋 비교
=========================================================================
 | 그룹            | 새 그룹 띄우기 전            | 새 그룹 띄운 후            |
 |----------------|--------------------------|--------------------------|
 | cargo-notify   | 3건 소비, 오프셋 3        | 3건 유지, 오프셋 3        |
 | cargo-stats    | 아직 생성 전               | 3건 소비, 오프셋 3        |
=========================================================================
```

### 주요 코드

- `CargoArrivedEvent`: 화물 도착 이벤트 모델 (`eventId`, `type`, `cargoId`, `occurredAt`)
- `CargoEventProducer`: `cargo.events` 토픽에 이벤트를 1회 발행
- `CargoNotifyConsumer`: 기존 알림 그룹(`cargo-notify`)
- `CargoStatsConsumer`: 뒤늦게 추가되는 통계 그룹(`cargo-stats`, `autoStartup = "false"`)
- `NewConsumerGroupReplayTest`: Testcontainers + `AdminClient` 기반 시나리오 검증 테스트
