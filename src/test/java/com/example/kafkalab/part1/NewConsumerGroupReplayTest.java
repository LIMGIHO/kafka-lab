package com.example.kafkalab.part1;

import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.listener.MessageListenerContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.postgresql.PostgreSQLContainer;
import org.testcontainers.utility.DockerImageName;

import java.time.Duration;
import java.time.OffsetDateTime;
import java.util.List;
import java.util.Map;
import java.util.OptionalLong;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

@SpringBootTest
@Testcontainers
class NewConsumerGroupReplayTest {

	@Container
	@ServiceConnection
	static final KafkaContainer kafka = new KafkaContainer(DockerImageName.parse("apache/kafka:4.1.2"));

	@Container
	@ServiceConnection
	static final PostgreSQLContainer postgres = new PostgreSQLContainer(DockerImageName.parse("postgres:17-alpine"));

	@Autowired
	private CargoEventProducer producer;

	@Autowired
	private CargoNotifyConsumer notifyConsumer;

	@Autowired
	private CargoStatsConsumer statsConsumer;

	@Autowired
	private KafkaListenerEndpointRegistry listenerRegistry;

	@BeforeEach
	void setUp() {
		notifyConsumer.clear();
		statsConsumer.clear();
	}

	@Test
	@DisplayName("발행 쪽을 건드리지 않고, 뒤늦게 추가된 통계 그룹이 이미 발행된 이벤트 3건을 처음부터 독립 소비한다")
	void newConsumerGroupReadsAlreadyPublishedEventsWithoutRepublishing() throws Exception {
		// Given: 어제 화물 3건 도착 이벤트가 cargo.events 토픽에 1회 발행된다.
		List<CargoArrivedEvent> events = List.of(
				CargoArrivedEvent.arrived("evt-001", "C-101", OffsetDateTime.parse("2026-12-09T10:04:00+09:00")),
				CargoArrivedEvent.arrived("evt-002", "C-102", OffsetDateTime.parse("2026-12-09T10:05:00+09:00")),
				CargoArrivedEvent.arrived("evt-003", "C-103", OffsetDateTime.parse("2026-12-09T10:06:00+09:00"))
		);

		events.forEach(producer::publish);

		// Step 1: 기존 알림 그룹(cargo-notify)이 3건을 모두 소비하고 오프셋 3을 커밋한다.
		await().atMost(Duration.ofSeconds(15)).untilAsserted(() -> {
			assertThat(notifyConsumer.getReceived()).hasSize(3);
			assertThat(findCommittedOffset(CargoKafkaConfig.GROUP_NOTIFY)).hasValue(3L);
		});

		OptionalLong notifyOffsetBefore = findCommittedOffset(CargoKafkaConfig.GROUP_NOTIFY);
		OptionalLong statsOffsetBefore = findCommittedOffset(CargoKafkaConfig.GROUP_STATS);

		assertThat(notifyOffsetBefore).hasValue(3L);
		assertThat(statsOffsetBefore).isEmpty();

		// Step 2: 새 이벤트를 발행하지 않고, 오늘 새로 만든 통계 그룹(cargo-stats)만 뒤늦게 기동한다.
		MessageListenerContainer statsContainer = listenerRegistry.getListenerContainer(CargoStatsConsumer.LISTENER_ID);
		assertThat(statsContainer).isNotNull();
		statsContainer.start();

		// Step 3: 통계 그룹이 토픽에 보관돼 있던 evt-001 ~ evt-003을 오프셋 0부터 읽어 집계한다.
		await().atMost(Duration.ofSeconds(15)).untilAsserted(() -> {
			assertThat(statsConsumer.getArrivedCount()).isEqualTo(3);
			assertThat(findCommittedOffset(CargoKafkaConfig.GROUP_STATS)).hasValue(3L);
		});

		OptionalLong notifyOffsetAfter = findCommittedOffset(CargoKafkaConfig.GROUP_NOTIFY);
		OptionalLong statsOffsetAfter = findCommittedOffset(CargoKafkaConfig.GROUP_STATS);

		// Step 4: 기존 알림 그룹의 오프셋은 영향을 받지 않고 그대로 3이며, 통계 그룹도 같은 3건을 소비했다.
		assertThat(notifyOffsetAfter).hasValue(3L);
		assertThat(statsOffsetAfter).hasValue(3L);
		assertThat(statsConsumer.getReceived())
				.extracting(r -> r.offset() + ":" + r.event().eventId())
				.containsExactly("0:evt-001", "1:evt-002", "2:evt-003");

		printComparisonReport(notifyOffsetBefore, statsOffsetBefore, notifyOffsetAfter, statsOffsetAfter);
	}

	private OptionalLong findCommittedOffset(String groupId) throws Exception {
		TopicPartition partition0 = new TopicPartition(CargoKafkaConfig.TOPIC_CARGO_EVENTS, 0);
		try (AdminClient admin = AdminClient.create(
				Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers()))) {
			Map<TopicPartition, OffsetAndMetadata> offsets = admin
					.listConsumerGroupOffsets(groupId)
					.partitionsToOffsetAndMetadata()
					.get();
			OffsetAndMetadata metadata = offsets.get(partition0);
			return metadata == null ? OptionalLong.empty() : OptionalLong.of(metadata.offset());
		}
	}

	private void printComparisonReport(
			OptionalLong notifyBefore,
			OptionalLong statsBefore,
			OptionalLong notifyAfter,
			OptionalLong statsAfter
	) {
		System.out.println();
		System.out.println("============================================================================");
		System.out.println(" [Part 1 검증] 새 컨슈머 그룹이 이미 발행된 이벤트를 처음부터 독립 소비하는가?");
		System.out.println(" - 상황: 어제는 알림만 보냈고, 오늘 통계 서비스가 새로 추가됨");
		System.out.println(" - 검증: 발행 코드를 건드리지 않고 새 그룹(cargo-stats)이 어제 3건을 읽는지 확인");
		System.out.println("============================================================================");
		System.out.println();
		System.out.println(" [1단계] 화물 도착 이벤트 3건 발행 -> cargo.events 토픽 적재 (Append-only)");
		System.out.println("   +--------------+--------------+--------------+");
		System.out.println("   | offset 0     | offset 1     | offset 2     |");
		System.out.println("   | evt-001      | evt-002      | evt-003      |");
		System.out.println("   | C-101 도착   | C-102 도착   | C-103 도착   |");
		System.out.println("   +--------------+--------------+--------------+");
		System.out.println();
		System.out.println(" [2단계] 기존 알림 그룹(cargo-notify)이 먼저 3건 소비 완료");
		System.out.printf("   -> cargo-notify : 0 -> 1 -> 2 소비 완료 (커밋 오프셋: %s)%n", formatOffset(notifyBefore));
		System.out.printf("   -> cargo-stats  : %s%n", formatOffset(statsBefore));
		System.out.println();
		System.out.println(" [3단계] 새 이벤트 발행 없이, 통계 그룹(cargo-stats) 뒤늦게 기동");
		System.out.printf("   -> cargo-stats  : 0 -> 1 -> 2 처음부터 소비 (집계: %d건, 커밋 오프셋: %s)%n",
				statsConsumer.getArrivedCount(), formatOffset(statsAfter));
		System.out.printf("   -> cargo-notify : 기존 오프셋 영향 없음 (커밋 오프셋: %s 유지)%n", formatOffset(notifyAfter));
		System.out.println();
		System.out.println(" +----------------+------------------------+------------------------+");
		System.out.println(" | 컨슈머 그룹    | 새 그룹 띄우기 전      | 새 그룹 띄운 후        |");
		System.out.println(" +----------------+------------------------+------------------------+");
		System.out.printf(" | cargo-notify   | 3건 소비 (오프셋 %s)    | 3건 유지 (오프셋 %s)    |%n",
				formatOffset(notifyBefore), formatOffset(notifyAfter));
		System.out.printf(" | cargo-stats    | 아직 생성 전           | 3건 소비 (오프셋 %s)    |%n",
				formatOffset(statsAfter));
		System.out.println(" +----------------+------------------------+------------------------+");
		System.out.println();
	}

	private String formatOffset(OptionalLong offset) {
		return offset.isPresent() ? String.valueOf(offset.getAsLong()) : "아직 생성 전";
	}
}
