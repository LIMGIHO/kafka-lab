package com.example.kafkalab.part2;

import com.example.kafkalab.part1.CargoArrivedEvent;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.kafka.core.KafkaTemplate;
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
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest
@Testcontainers
class Part2OffsetCommitTest {

	@Container
	@ServiceConnection
	static final KafkaContainer kafka = new KafkaContainer(DockerImageName.parse("apache/kafka:4.1.2"));

	@Container
	@ServiceConnection
	static final PostgreSQLContainer postgres = new PostgreSQLContainer(DockerImageName.parse("postgres:17-alpine"));

	@Autowired
	private KafkaTemplate<String, CargoArrivedEvent> kafkaTemplate;

	@Autowired
	private CargoDailyStatService statService;

	private static final LocalDate STAT_DATE = LocalDate.of(2026, 12, 9);

	@BeforeEach
	void setUp() {
		statService.resetAll();
	}

	@Test
	@DisplayName("같은 그룹이 정상 중단 후 재시작하면 earliest 옵션이 있어도 커밋 오프셋 3부터 남은 2건만 이어 읽는다")
	void sameGroupResumesFromCommittedOffsetEvenWithEarliest() throws Exception {
		String topic = "cargo.events.part2.resume";
		String groupId = "cargo-stats-resume";
		createSinglePartitionTopic(topic);

		// 1편 종료 상태 재현: evt-001 ~ evt-003 발행 후 3건 소비 및 커밋 오프셋 3 저장
		publish(topic,
				CargoArrivedEvent.arrived("evt-001", "C-101", OffsetDateTime.parse("2026-12-09T10:04:00+09:00")),
				CargoArrivedEvent.arrived("evt-002", "C-102", OffsetDateTime.parse("2026-12-09T10:05:00+09:00")),
				CargoArrivedEvent.arrived("evt-003", "C-103", OffsetDateTime.parse("2026-12-09T10:06:00+09:00"))
		);

		try (KafkaConsumer<String, CargoArrivedEvent> firstSession = createManualConsumer(groupId)) {
			firstSession.subscribe(List.of(topic));
			List<ConsumerRecord<String, CargoArrivedEvent>> batch = pollExact(firstSession, 3);
			for (ConsumerRecord<String, CargoArrivedEvent> record : batch) {
				statService.applyIdempotent(record.value());
				commitNextOffset(firstSession, record);
			}
		}

		// 중단 중 evt-004, evt-005 추가 발행 -> Lag = 2
		publish(topic,
				CargoArrivedEvent.arrived("evt-004", "C-104", OffsetDateTime.parse("2026-12-09T10:07:00+09:00")),
				CargoArrivedEvent.arrived("evt-005", "C-105", OffsetDateTime.parse("2026-12-09T10:08:00+09:00"))
		);

		long committedBefore = committedOffset(topic, groupId);
		long endOffsetBefore = endOffset(topic);
		long lagBefore = endOffsetBefore - committedBefore;
		int dbCountBefore = statService.getArrivedCount(STAT_DATE);

		assertThat(dbCountBefore).isEqualTo(3);
		assertThat(committedBefore).isEqualTo(3L);
		assertThat(lagBefore).isEqualTo(2L);

		// 같은 그룹(earliest 유지) 재시작 -> 0이 아니라 3번(evt-004), 4번(evt-005)만 이어 읽기
		List<ConsumerRecord<String, CargoArrivedEvent>> resumed;
		try (KafkaConsumer<String, CargoArrivedEvent> secondSession = createManualConsumer(groupId)) {
			secondSession.subscribe(List.of(topic));
			resumed = pollExact(secondSession, 2);
			for (ConsumerRecord<String, CargoArrivedEvent> record : resumed) {
				statService.applyIdempotent(record.value());
				commitNextOffset(secondSession, record);
			}
		}

		long committedAfter = committedOffset(topic, groupId);
		long lagAfter = endOffset(topic) - committedAfter;
		int dbCountAfter = statService.getArrivedCount(STAT_DATE);

		assertThat(resumed)
				.extracting(r -> r.offset() + ":" + r.value().eventId())
				.containsExactly("3:evt-004", "4:evt-005");
		assertThat(dbCountAfter).isEqualTo(5);
		assertThat(committedAfter).isEqualTo(5L);
		assertThat(lagAfter).isEqualTo(0L);

		System.out.println();
		System.out.println("============================================================================");
		System.out.println(" [Part 2 - 실험 1] 같은 그룹 정상 재시작 (auto.offset.reset=earliest 유지)");
		System.out.println(" +----------------------+--------+--------+--------+-----------------------+");
		System.out.println(" | 시점                 | DB건수 | 책갈피 | Lag    | 재시작 후 읽은 칸     |");
		System.out.println(" +----------------------+--------+--------+--------+-----------------------+");
		System.out.printf(" | 중단 중 2건 추가     | %d건    | %d      | %d      | -                     |%n",
				dbCountBefore, committedBefore, lagBefore);
		System.out.printf(" | 같은 그룹 재시작 후  | %d건    | %d      | %d      | 3(evt-004), 4(evt-005)|%n",
				dbCountAfter, committedAfter, lagAfter);
		System.out.println(" +----------------------+--------+--------+--------+-----------------------+");
		System.out.println();
	}

	@Test
	@DisplayName("DB 저장 후 오프셋 커밋 전 크래시 시 evt-004가 재수신되며, 멱등성 전에는 +2, 적용 후에는 +1로 집계된다")
	void crashBeforeOffsetCommit_causesDuplicateWithoutIdempotency_andPreventedWithEventId() throws Exception {
		String topic = "cargo.events.part2.crash";
		createSinglePartitionTopic(topic);

		// 한국 영업일 기준 동일 날짜(2026-12-09) 확인용: +09:00과 UTC(Z) 혼합
		CargoArrivedEvent evt4 = CargoArrivedEvent.arrived("evt-004", "C-104", OffsetDateTime.parse("2026-12-09T00:30:00+09:00"));
		publish(topic, evt4);

		// [A] 멱등성 방어 없음(applyNaive): DB 저장 직후 오프셋 커밋 없이 크래시 -> 재시작 시 재수신 -> +2
		int naiveDeliveredCount = 0;
		String naiveGroup = "cargo-stats-naive";
		try (KafkaConsumer<String, CargoArrivedEvent> crashed = createManualConsumer(naiveGroup)) {
			crashed.subscribe(List.of(topic));
			ConsumerRecord<String, CargoArrivedEvent> rec = pollExact(crashed, 1).get(0);
			naiveDeliveredCount++;
			statService.applyNaive(rec.value());
			// 오프셋 커밋 직전 서버 크래시 시뮬레이션 (commitSync 미호출 상태로 종료)
		}
		try (KafkaConsumer<String, CargoArrivedEvent> restarted = createManualConsumer(naiveGroup)) {
			restarted.subscribe(List.of(topic));
			ConsumerRecord<String, CargoArrivedEvent> rec = pollExact(restarted, 1).get(0);
			naiveDeliveredCount++;
			statService.applyNaive(rec.value());
			commitNextOffset(restarted, rec);
		}
		int naiveIncrease = statService.getArrivedCount(STAT_DATE);

		// DB 초기화 후 동일 장애를 멱등성(applyIdempotent)으로 재실행
		statService.resetAll();

		// [B] eventId 멱등성 적용(applyIdempotent): 동일하게 2회 수신되지만 DB 증가분은 +1 유지
		int idempotentDeliveredCount = 0;
		String idempotentGroup = "cargo-stats-idempotent";
		try (KafkaConsumer<String, CargoArrivedEvent> crashed = createManualConsumer(idempotentGroup)) {
			crashed.subscribe(List.of(topic));
			ConsumerRecord<String, CargoArrivedEvent> rec = pollExact(crashed, 1).get(0);
			idempotentDeliveredCount++;
			boolean applied = statService.applyIdempotent(rec.value());
			assertThat(applied).isTrue();
			// 오프셋 커밋 직전 서버 크래시 시뮬레이션
		}
		try (KafkaConsumer<String, CargoArrivedEvent> restarted = createManualConsumer(idempotentGroup)) {
			restarted.subscribe(List.of(topic));
			ConsumerRecord<String, CargoArrivedEvent> rec = pollExact(restarted, 1).get(0);
			idempotentDeliveredCount++;
			boolean applied = statService.applyIdempotent(rec.value());
			assertThat(applied).isFalse(); // 중복 무시
			commitNextOffset(restarted, rec);
		}
		int idempotentIncrease = statService.getArrivedCount(STAT_DATE);
		long finalOffset = committedOffset(topic, idempotentGroup);

		assertThat(naiveDeliveredCount).isEqualTo(2);
		assertThat(naiveIncrease).isEqualTo(2);
		assertThat(idempotentDeliveredCount).isEqualTo(2);
		assertThat(idempotentIncrease).isEqualTo(1);
		assertThat(finalOffset).isEqualTo(1L);

		System.out.println();
		System.out.println("============================================================================");
		System.out.println(" [Part 2 - 실험 2] DB 저장 후 오프셋 커밋 전 크래시 (evt-004 재수신 비교)");
		System.out.println(" +----------------------+--------------+-------------------+---------------+");
		System.out.println(" | 처리 방식            | evt-004 수신 | 통계 DB 증가분    | 최종 책갈피   |");
		System.out.println(" +----------------------+--------------+-------------------+---------------+");
		System.out.printf(" | 멱등성 방어 없음     | %d회          | +%d (중복 집계!)   | 1             |%n",
				naiveDeliveredCount, naiveIncrease);
		System.out.printf(" | eventId 멱등성 적용  | %d회          | +%d (중복 무시)    | %d             |%n",
				idempotentDeliveredCount, idempotentIncrease, finalOffset);
		System.out.println(" +----------------------+--------------+-------------------+---------------+");
		System.out.println();
	}

	private void createSinglePartitionTopic(String topic) throws Exception {
		try (AdminClient admin = AdminClient.create(
				Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers()))) {
			admin.createTopics(List.of(new NewTopic(topic, 1, (short) 1))).all().get();
		}
	}

	private void publish(String topic, CargoArrivedEvent... events) throws Exception {
		for (CargoArrivedEvent event : events) {
			kafkaTemplate.send(topic, event.cargoId(), event).get();
		}
	}

	private KafkaConsumer<String, CargoArrivedEvent> createManualConsumer(String groupId) {
		Map<String, Object> props = new HashMap<>();
		props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers());
		props.put(ConsumerConfig.GROUP_ID_CONFIG, groupId);
		props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
		props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
		props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
		props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, JacksonJsonDeserializer.class);
		props.put(JacksonJsonDeserializer.TRUSTED_PACKAGES, "com.example.kafkalab.*");
		props.put(JacksonJsonDeserializer.VALUE_DEFAULT_TYPE, CargoArrivedEvent.class.getName());
		return new KafkaConsumer<>(props);
	}

	private List<ConsumerRecord<String, CargoArrivedEvent>> pollExact(
			KafkaConsumer<String, CargoArrivedEvent> consumer,
			int expectedCount
	) {
		List<ConsumerRecord<String, CargoArrivedEvent>> collected = new ArrayList<>();
		long deadline = System.currentTimeMillis() + 15_000;
		while (collected.size() < expectedCount && System.currentTimeMillis() < deadline) {
			ConsumerRecords<String, CargoArrivedEvent> records = consumer.poll(Duration.ofMillis(200));
			records.forEach(collected::add);
		}
		assertThat(collected).hasSize(expectedCount);
		return collected;
	}

	private void commitNextOffset(
			KafkaConsumer<String, CargoArrivedEvent> consumer,
			ConsumerRecord<String, CargoArrivedEvent> record
	) {
		TopicPartition tp = new TopicPartition(record.topic(), record.partition());
		consumer.commitSync(Collections.singletonMap(tp, new OffsetAndMetadata(record.offset() + 1)));
	}

	private long committedOffset(String topic, String groupId) throws Exception {
		TopicPartition tp = new TopicPartition(topic, 0);
		try (AdminClient admin = AdminClient.create(
				Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers()))) {
			OffsetAndMetadata meta = admin.listConsumerGroupOffsets(groupId)
					.partitionsToOffsetAndMetadata()
					.get()
					.get(tp);
			return meta == null ? -1L : meta.offset();
		}
	}

	private long endOffset(String topic) {
		TopicPartition tp = new TopicPartition(topic, 0);
		try (KafkaConsumer<String, CargoArrivedEvent> inspector = createManualConsumer("inspector-" + topic)) {
			return inspector.endOffsets(List.of(tp)).get(tp);
		}
	}
}
