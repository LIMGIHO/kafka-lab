package com.example.kafkalab.part5;

import com.example.kafkalab.part1.CargoArrivedEvent;
import com.example.kafkalab.part2.CargoDailyStatService;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.kafka.support.serializer.JacksonJsonDeserializer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.postgresql.PostgreSQLContainer;
import org.testcontainers.utility.DockerImageName;

import java.time.Duration;
import java.time.LocalDate;
import java.time.OffsetDateTime;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@SpringBootTest
@Testcontainers
class Part5OutboxTest {

	@Container
	@ServiceConnection
	static final KafkaContainer kafka = new KafkaContainer(DockerImageName.parse("apache/kafka:4.1.2"));

	@Container
	@ServiceConnection
	static final PostgreSQLContainer postgres = new PostgreSQLContainer(DockerImageName.parse("postgres:17-alpine"));

	@Autowired
	private Part5CargoService cargoService;

	@Autowired
	private Part5OutboxRelay relay;

	@Autowired
	private CargoDailyStatService statService;

	@BeforeEach
	void setUp() {
		cargoService.resetAll();
		statService.resetAll();
	}

	@Test
	@DisplayName("Dual Write 두 사례: DB 커밋 후 발행 전 크래시(누락)와 @Transactional 내 발행 후 DB 롤백(유령 발행)을 재현한다")
	void dualWriteTwoFailureCases() throws Exception {
		String topicCase1 = "cargo.events.part5.dualwrite.case1";
		String topicCase2 = "cargo.events.part5.dualwrite.case2";
		createTopic(topicCase1);
		createTopic(topicCase2);

		// 사례 1: DB 커밋은 성공했지만 Kafka 발행 직전 크래시 -> DB=ARRIVED, 토픽=0건
		cargoService.markArrivedDbOnly("evt-dw-1", "C-DW1", OffsetDateTime.parse("2026-12-18T10:01:00+09:00"));
		// (여기서 publish 호출 전 서버 중단 가정)
		List<ConsumerRecord<String, CargoArrivedEvent>> case1Records = readAllAvailable(topicCase1, "dw-case1", 0);
		assertThat(cargoService.findCargoStatus("C-DW1")).isEqualTo("ARRIVED");
		assertThat(case1Records).isEmpty();

		// 사례 2: @Transactional 안에서 Kafka 발행 성공 후 DB 롤백 -> DB=없음, 토픽=1건(유령 이벤트)
		assertThatThrownBy(() -> cargoService.publishInsideTxThenRollback(
				topicCase2, "evt-dw-2", "C-DW2", OffsetDateTime.parse("2026-12-18T10:02:00+09:00")))
				.isInstanceOf(IllegalStateException.class);
		List<ConsumerRecord<String, CargoArrivedEvent>> case2Records = readAllAvailable(topicCase2, "dw-case2", 1);
		assertThat(cargoService.findCargoStatus("C-DW2")).isNull();
		assertThat(case2Records).hasSize(1);
		assertThat(case2Records.get(0).value().eventId()).isEqualTo("evt-dw-2");

		System.out.println();
		System.out.println("==========================================================================");
		System.out.println(" [Part 5 - 실험 1] Dual Write 두 가지 불일치 사례 재현");
		System.out.println(" +------------------------------------+-----------+------------+");
		System.out.println(" | 시나리오                           | 화물 DB   | Kafka 토픽 |");
		System.out.println(" +------------------------------------+-----------+------------+");
		System.out.println(" | 사례 1: DB 커밋 후 발행 전 크래시  | ARRIVED   | 0건 (누락) |");
		System.out.println(" | 사례 2: 트랜잭션 내 발행 후 롤백   | 없음      | 1건 (유령) |");
		System.out.println(" +------------------------------------+-----------+------------+");
		System.out.println();
	}

	@Test
	@DisplayName("아웃박스 원자성: 트랜잭션 롤백 시 outbox도 남지 않고, 커밋 후 발행 실패 시 PENDING이 남아 다음 회차에 복구된다")
	void outboxAtomicityAndRelayRecovery() throws Exception {
		String topic = "cargo.events.part5.outbox.recovery";
		createTopic(topic);

		// 1) 업무 트랜잭션 롤백 -> cargos와 outbox_events 모두 롤백됨
		assertThatThrownBy(() -> cargoService.recordEventWithOutbox(
				"evt-rb", "CargoArrived", "C-RB", "ARRIVED",
				OffsetDateTime.parse("2026-12-18T10:03:00+09:00"), true))
				.isInstanceOf(IllegalStateException.class);
		assertThat(cargoService.findCargoStatus("C-RB")).isNull();
		assertThat(cargoService.findAllOutboxEvents()).isEmpty();

		// 2) 업무 트랜잭션 커밋 -> cargos=ARRIVED + outbox_events=PENDING 함께 저장
		cargoService.recordEventWithOutbox(
				"evt-ok", "CargoArrived", "C-OK", "ARRIVED",
				OffsetDateTime.parse("2026-12-18T10:04:00+09:00"), false);
		assertThat(cargoService.findCargoStatus("C-OK")).isEqualTo("ARRIVED");
		assertThat(cargoService.findAllOutboxEvents())
				.extracting(OutboxEventRow::status)
				.containsExactly("PENDING");

		// 3) 1회차 릴레이 발행 실패 -> 여전히 PENDING 유지
		int firstPublished = relay.publishPending(topic, row -> true, row -> false);
		assertThat(firstPublished).isEqualTo(0);
		assertThat(cargoService.findAllOutboxEvents())
				.extracting(OutboxEventRow::status)
				.containsExactly("PENDING");

		// 4) 2회차 릴레이 복구 발행 -> PUBLISHED 갱신 및 토픽 1건 발행
		int secondPublished = relay.publishPending(topic);
		assertThat(secondPublished).isEqualTo(1);
		assertThat(cargoService.findAllOutboxEvents())
				.extracting(OutboxEventRow::status)
				.containsExactly("PUBLISHED");
		List<ConsumerRecord<String, CargoArrivedEvent>> records = readAllAvailable(topic, "outbox-rec", 1);
		assertThat(records).extracting(r -> r.value().eventId()).containsExactly("evt-ok");
	}

	@Test
	@DisplayName("릴레이가 Kafka 발행 후 PUBLISHED 갱신 전 크래시하면 토픽에 2건 중복 발행되지만, 2편 멱등 소비자는 +1만 집계한다")
	void relayCrashAfterSendCausesDuplicate_andPart2IdempotentConsumerProtectsStats() throws Exception {
		String topic = "cargo.events.part5.outbox.duplicate";
		createTopic(topic);

		cargoService.recordEventWithOutbox(
				"evt-dup-501", "CargoArrived", "C-501", "ARRIVED",
				OffsetDateTime.parse("2026-12-18T10:05:00+09:00"), false);

		// 1회차: Kafka 발행은 성공했지만 PUBLISHED 갱신 직전 크래시 -> 여전히 PENDING
		relay.publishPending(topic, row -> false, row -> true);
		assertThat(cargoService.findAllOutboxEvents())
				.extracting(OutboxEventRow::status)
				.containsExactly("PENDING");

		// 2회차: 릴레이 재시작 후 같은 eventId를 한 번 더 발행 -> 토픽에 2건 적재, 상태는 PUBLISHED
		int published = relay.publishPending(topic);
		assertThat(published).isEqualTo(1);
		assertThat(cargoService.findAllOutboxEvents())
				.extracting(OutboxEventRow::status)
				.containsExactly("PUBLISHED");

		List<ConsumerRecord<String, CargoArrivedEvent>> records = readAllAvailable(topic, "outbox-dup", 2);
		assertThat(records).extracting(r -> r.value().eventId())
				.containsExactly("evt-dup-501", "evt-dup-501");

		// 2편의 멱등 소비자(CargoDailyStatService)가 2건을 모두 받아도 통계 DB는 +1만 증가
		for (ConsumerRecord<String, CargoArrivedEvent> record : records) {
			statService.applyIdempotent(record.value());
		}
		int statCount = statService.getArrivedCount(LocalDate.of(2026, 12, 18));
		assertThat(statCount).isEqualTo(1);

		System.out.println();
		System.out.println("==========================================================================");
		System.out.println(" [Part 5 - 실험 2] 릴레이 발행 후 갱신 전 크래시 -> 토픽 중복 vs 2편 멱등 방어");
		System.out.println(" -> 토픽 적재 건수 (같은 eventId): " + records.size() + "건 (enable.idempotence 기본값이어도 발생)");
		System.out.println(" -> 2편 멱등 소비자 최종 통계 DB 증가분: +" + statCount + "건 (중복 무시)");
		System.out.println("==========================================================================");
		System.out.println();
	}

	@Test
	@DisplayName("같은 cargoId의 앞선 이벤트(CargoArrived) 발행이 실패하면 후속 이벤트(CargoCleared)를 보류해 도착 -> 통관 순서를 지킨다")
	void relayHoldsSubsequentEventForSameCargoIdUntilEarlierSucceeds() throws Exception {
		String topic = "cargo.events.part5.outbox.order";
		createTopic(topic);

		cargoService.recordEventWithOutbox(
				"evt-ord-1", "CargoArrived", "C-101", "ARRIVED",
				OffsetDateTime.parse("2026-12-18T10:10:00+09:00"), false);
		cargoService.recordEventWithOutbox(
				"evt-ord-2", "CargoCleared", "C-101", "CLEARED",
				OffsetDateTime.parse("2026-12-18T10:11:00+09:00"), false);

		// 1회차: CargoArrived 발행 일시 실패 -> 같은 cargoId(C-101)의 CargoCleared도 보류됨
		int firstPublished = relay.publishPending(topic, row -> "CargoArrived".equals(row.eventType()), row -> false);
		assertThat(firstPublished).isEqualTo(0);
		assertThat(cargoService.findAllOutboxEvents())
				.extracting(OutboxEventRow::status)
				.containsExactly("PENDING", "PENDING");

		// 2회차: 정상 복구 -> CargoArrived -> CargoCleared 순으로 기록됨
		int secondPublished = relay.publishPending(topic);
		assertThat(secondPublished).isEqualTo(2);

		List<ConsumerRecord<String, CargoArrivedEvent>> records = readAllAvailable(topic, "outbox-order", 2);
		assertThat(records)
				.extracting(r -> r.value().type())
				.containsExactly("CargoArrived", "CargoCleared");

		System.out.println();
		System.out.println("==========================================================================");
		System.out.println(" [Part 5 - 실험 3] 같은 cargoId 앞선 이벤트 실패 시 후속 이벤트 보류 확인");
		System.out.println(" -> 1회차(CargoArrived 실패): CargoCleared도 함께 보류 (PENDING 2건 유지)");
		System.out.println(" -> 2회차 복구 후 토픽 기록 순서: " + records.stream().map(r -> r.value().type()).toList());
		System.out.println("==========================================================================");
		System.out.println();
	}

	private void createTopic(String topic) throws Exception {
		try (AdminClient admin = AdminClient.create(
				Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers()))) {
			admin.createTopics(List.of(new NewTopic(topic, 1, (short) 1))).all().get();
		}
	}

	private List<ConsumerRecord<String, CargoArrivedEvent>> readAllAvailable(
			String topic, String groupId, int minExpected
	) {
		Map<String, Object> props = new HashMap<>();
		props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers());
		props.put(ConsumerConfig.GROUP_ID_CONFIG, groupId);
		props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
		props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
		props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
		props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, JacksonJsonDeserializer.class);
		props.put(JacksonJsonDeserializer.TRUSTED_PACKAGES, "com.example.kafkalab.*");
		props.put(JacksonJsonDeserializer.VALUE_DEFAULT_TYPE, CargoArrivedEvent.class.getName());

		List<ConsumerRecord<String, CargoArrivedEvent>> collected = new ArrayList<>();
		try (KafkaConsumer<String, CargoArrivedEvent> consumer = new KafkaConsumer<>(props)) {
			consumer.subscribe(List.of(topic));
			long deadline = System.currentTimeMillis() + (minExpected == 0 ? 1500 : 12_000);
			while (System.currentTimeMillis() < deadline) {
				ConsumerRecords<String, CargoArrivedEvent> records = consumer.poll(Duration.ofMillis(200));
				records.forEach(collected::add);
				if (minExpected > 0 && collected.size() >= minExpected) {
					break;
				}
			}
		}
		return collected;
	}
}
