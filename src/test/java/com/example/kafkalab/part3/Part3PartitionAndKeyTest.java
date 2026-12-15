package com.example.kafkalab.part3;

import com.example.kafkalab.part1.CargoArrivedEvent;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.NewPartitions;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.kafka.support.serializer.JacksonJsonSerializer;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.kafka.support.serializer.JacksonJsonDeserializer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.postgresql.PostgreSQLContainer;
import org.testcontainers.utility.DockerImageName;

import java.time.Duration;
import java.time.OffsetDateTime;
import java.util.Arrays;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

@SpringBootTest
@Testcontainers
class Part3PartitionAndKeyTest {

	@Container
	@ServiceConnection
	static final KafkaContainer kafka = new KafkaContainer(DockerImageName.parse("apache/kafka:4.1.2"));

	@Container
	@ServiceConnection
	static final PostgreSQLContainer postgres = new PostgreSQLContainer(DockerImageName.parse("postgres:17-alpine"));

	@Autowired
	private KafkaTemplate<String, CargoArrivedEvent> kafkaTemplate;

	@Test
	@DisplayName("파티션 1개에 같은 그룹 컨슈머 2대를 띄우면 할당 파티션 수가 1과 0으로 나뉘고 1대는 논다")
	void twoConsumersOnSinglePartition_onlyOneGetsAssigned() throws Exception {
		String topic = "cargo.events.part3.test.single";
		String groupId = "cargo-stats-single-test";
		createTopic(topic, 1);

		for (int i = 1; i <= 6; i++) {
			CargoArrivedEvent event = CargoArrivedEvent.arrived(
					"evt-30" + i, "C-10" + i, OffsetDateTime.parse("2026-12-10T10:0" + i + ":00+09:00"));
			kafkaTemplate.send(topic, event.cargoId(), event).get();
		}

		AtomicInteger c1Assigned = new AtomicInteger(-1);
		AtomicInteger c2Assigned = new AtomicInteger(-1);
		AtomicInteger c1Consumed = new AtomicInteger(0);
		AtomicInteger c2Consumed = new AtomicInteger(0);

		ExecutorService pool = Executors.newFixedThreadPool(2);
		try {
			Future<?> f1 = pool.submit(() -> consumeLoop(topic, groupId, c1Assigned, c1Consumed, c2Consumed, 6));
			Future<?> f2 = pool.submit(() -> consumeLoop(topic, groupId, c2Assigned, c2Consumed, c1Consumed, 6));
			f1.get();
			f2.get();
		} finally {
			pool.shutdownNow();
		}

		int[] assignedSorted = new int[]{c1Assigned.get(), c2Assigned.get()};
		int[] consumedSorted = new int[]{c1Consumed.get(), c2Consumed.get()};
		Arrays.sort(assignedSorted);
		Arrays.sort(consumedSorted);

		assertThat(assignedSorted).containsExactly(0, 1);
		assertThat(consumedSorted).containsExactly(0, 6);

		System.out.println();
		System.out.println("==========================================================================");
		System.out.println(" [Part 3 - 실험 1] 파티션 1개 + 같은 그룹 컨슈머 2대 할당 결과");
		System.out.println(" +--------------+------------------+------------------+");
		System.out.println(" | 컨슈머       | 할당 파티션 수   | 소비한 이벤트 수 |");
		System.out.println(" +--------------+------------------+------------------+");
		System.out.printf(" | Consumer 1   | %d개              | %d건              |%n", c1Assigned.get(), c1Consumed.get());
		System.out.printf(" | Consumer 2   | %d개              | %d건              |%n", c2Assigned.get(), c2Consumed.get());
		System.out.println(" +--------------+------------------+------------------+");
		System.out.println();
	}

	@Test
	@DisplayName("파티션을 1개에서 3개로 늘리면 컨슈머 2대가 병렬 소비하고, 일부 cargoId의 파티션 매핑이 바뀐다")
	void expandingPartitions_enablesParallelism_andChangesKeyPartitionMapping() throws Exception {
		String topic = "cargo.events.part3.test.expand";
		String groupId = "cargo-stats-expand-test";
		createTopic(topic, 1);

		List<String> cargoKeys = List.of("C-101", "C-102", "C-103", "C-104", "C-105", "C-106");
		Map<String, Integer> beforePartitions = new LinkedHashMap<>();
		for (int i = 0; i < cargoKeys.size(); i++) {
			String key = cargoKeys.get(i);
			CargoArrivedEvent event = CargoArrivedEvent.arrived(
					"evt-before-" + (i + 1), key, OffsetDateTime.parse("2026-12-10T10:0" + (i + 1) + ":00+09:00"));
			SendResult<String, CargoArrivedEvent> result = kafkaTemplate.send(topic, key, event).get();
			beforePartitions.put(key, result.getRecordMetadata().partition());
		}
		assertThat(beforePartitions.values()).containsOnly(0);

		// 파티션 1 -> 3 확장
		try (AdminClient admin = AdminClient.create(
				Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers()))) {
			admin.createPartitions(Map.of(topic, NewPartitions.increaseTo(3))).all().get();
		}

		// 확장된 메타데이터(3개 파티션)를 반영한 새 프로듀서로 같은 Key 재발행
		Map<String, Integer> afterPartitions = new LinkedHashMap<>();
		try (KafkaProducer<String, CargoArrivedEvent> refreshedProducer = createFreshProducer()) {
			await().atMost(Duration.ofSeconds(15))
					.until(() -> refreshedProducer.partitionsFor(topic).size() == 3);

			for (int i = 0; i < cargoKeys.size(); i++) {
				String key = cargoKeys.get(i);
				CargoArrivedEvent event = CargoArrivedEvent.arrived(
						"evt-after-" + (i + 1), key, OffsetDateTime.parse("2026-12-10T11:0" + (i + 1) + ":00+09:00"));
				RecordMetadata meta = refreshedProducer.send(new ProducerRecord<>(topic, key, event)).get();
				afterPartitions.put(key, meta.partition());
			}
		}

		long movedKeys = cargoKeys.stream()
				.filter(k -> !beforePartitions.get(k).equals(afterPartitions.get(k)))
				.count();
		assertThat(movedKeys).isGreaterThan(0);

		// 확장된 3개 파티션에 같은 그룹 컨슈머 2대를 띄워 병렬 할당(1개, 2개) 확인
		AtomicInteger c1Assigned = new AtomicInteger(-1);
		AtomicInteger c2Assigned = new AtomicInteger(-1);
		AtomicInteger c1Consumed = new AtomicInteger(0);
		AtomicInteger c2Consumed = new AtomicInteger(0);

		ExecutorService pool = Executors.newFixedThreadPool(2);
		try {
			Future<?> f1 = pool.submit(() -> consumeLoop(topic, groupId, c1Assigned, c1Consumed, c2Consumed, 12));
			Future<?> f2 = pool.submit(() -> consumeLoop(topic, groupId, c2Assigned, c2Consumed, c1Consumed, 12));
			f1.get();
			f2.get();
		} finally {
			pool.shutdownNow();
		}

		int[] assignedSorted = new int[]{c1Assigned.get(), c2Assigned.get()};
		Arrays.sort(assignedSorted);
		assertThat(assignedSorted).containsExactly(1, 2);
		assertThat(c1Consumed.get() + c2Consumed.get()).isEqualTo(12);

		System.out.println();
		System.out.println("==========================================================================");
		System.out.println(" [Part 3 - 실험 2] 파티션 1 -> 3 확장 후 Key별 파티션 매핑 변화");
		System.out.println(" +----------+------------------+------------------+--------------+");
		System.out.println(" | cargoId  | 확장 전 (1개)    | 확장 후 (3개)    | 매핑 변화    |");
		System.out.println(" +----------+------------------+------------------+--------------+");
		for (String key : cargoKeys) {
			int before = beforePartitions.get(key);
			int after = afterPartitions.get(key);
			String changed = before == after ? "유지" : "이동!";
			System.out.printf(" | %-8s | Partition %-6d | Partition %-6d | %-10s |%n", key, before, after, changed);
		}
		System.out.println(" +----------+------------------+------------------+--------------+");
		System.out.printf(" -> 확장 후 컨슈머 2대 할당: Consumer 1 (%d개, %d건), Consumer 2 (%d개, %d건)%n",
				c1Assigned.get(), c1Consumed.get(), c2Assigned.get(), c2Consumed.get());
		System.out.println("==========================================================================");
		System.out.println();
	}

	private KafkaProducer<String, CargoArrivedEvent> createFreshProducer() {
		Map<String, Object> props = new HashMap<>();
		props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers());
		props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
		props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, JacksonJsonSerializer.class);
		props.put(ProducerConfig.METADATA_MAX_AGE_CONFIG, 500);
		return new KafkaProducer<>(props);
	}

	private void createTopic(String topic, int partitions) throws Exception {
		try (AdminClient admin = AdminClient.create(
				Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers()))) {
			admin.createTopics(List.of(new NewTopic(topic, partitions, (short) 1))).all().get();
		}
	}

	private void consumeLoop(
			String topic,
			String groupId,
			AtomicInteger assignedCount,
			AtomicInteger myConsumed,
			AtomicInteger peerConsumed,
			int totalExpected
	) {
		Map<String, Object> props = new HashMap<>();
		props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers());
		props.put(ConsumerConfig.GROUP_ID_CONFIG, groupId);
		props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
		props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, true);
		props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
		props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, JacksonJsonDeserializer.class);
		props.put(JacksonJsonDeserializer.TRUSTED_PACKAGES, "com.example.kafkalab.*");
		props.put(JacksonJsonDeserializer.VALUE_DEFAULT_TYPE, CargoArrivedEvent.class.getName());

		try (KafkaConsumer<String, CargoArrivedEvent> consumer = new KafkaConsumer<>(props)) {
			consumer.subscribe(List.of(topic));
			long deadline = System.currentTimeMillis() + 15_000;
			long settleUntil = -1L;
			while (System.currentTimeMillis() < deadline) {
				ConsumerRecords<String, CargoArrivedEvent> records = consumer.poll(Duration.ofMillis(150));
				if (!records.isEmpty()) {
					myConsumed.addAndGet(records.count());
				}
				assignedCount.set(consumer.assignment().size());
				if (myConsumed.get() + peerConsumed.get() >= totalExpected) {
					if (settleUntil < 0) {
						settleUntil = System.currentTimeMillis() + 600;
					} else if (System.currentTimeMillis() >= settleUntil) {
						break;
					}
				}
			}
		}
	}
}
