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
		System.out.println("=========================================================================");
		System.out.println(" [Part 1 실험 결과] 새 컨슈머 그룹(cargo-stats) 추가 전/후 커밋 오프셋 비교");
		System.out.println("=========================================================================");
		System.out.printf(" | %-14s | %-24s | %-24s |%n", "그룹", "새 그룹 띄우기 전", "새 그룹 띄운 후");
		System.out.println(" |----------------|--------------------------|--------------------------|");
		System.out.printf(" | %-14s | 3건 소비, 오프셋 %-7s | 3건 유지, 오프셋 %-7s |%n",
				CargoKafkaConfig.GROUP_NOTIFY, formatOffset(notifyBefore), formatOffset(notifyAfter));
		System.out.printf(" | %-14s | %-24s | 3건 소비, 오프셋 %-7s |%n",
				CargoKafkaConfig.GROUP_STATS, formatOffset(statsBefore), formatOffset(statsAfter));
		System.out.println("=========================================================================");
		System.out.println();
	}

	private String formatOffset(OptionalLong offset) {
		return offset.isPresent() ? String.valueOf(offset.getAsLong()) : "아직 생성 전";
	}
}
