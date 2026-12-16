package com.example.kafkalab.part4;

import com.example.kafkalab.part1.CargoArrivedEvent;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.kafka.core.KafkaTemplate;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.postgresql.PostgreSQLContainer;
import org.testcontainers.utility.DockerImageName;

import java.time.Duration;
import java.time.OffsetDateTime;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

@SpringBootTest
@Testcontainers
class Part4RetryAndDltTest {

	@Container
	@ServiceConnection
	static final KafkaContainer kafka = new KafkaContainer(DockerImageName.parse("apache/kafka:4.1.2"));

	@Container
	@ServiceConnection
	static final PostgreSQLContainer postgres = new PostgreSQLContainer(DockerImageName.parse("postgres:17-alpine"));

	@Autowired
	private KafkaTemplate<String, CargoArrivedEvent> kafkaTemplate;

	@Autowired
	private Part4RetryConsumers consumers;

	@BeforeEach
	void setUp() {
		consumers.clear();
	}

	@Test
	@DisplayName("일시 장애(evt-002) 투입 시 Blocking Retry는 evt-003이 대기하고, Non-blocking Retry Topic은 evt-003을 먼저 처리한다")
	void blockingRetryBlocksEvt003_whileNonBlockingProcessesEvt003Immediately() throws Exception {
		List<CargoArrivedEvent> events = List.of(
				CargoArrivedEvent.arrived("evt-001", "C-101", OffsetDateTime.parse("2026-12-16T10:01:00+09:00")),
				CargoArrivedEvent.arrived("evt-002", "C-102", OffsetDateTime.parse("2026-12-16T10:02:00+09:00")),
				CargoArrivedEvent.arrived("evt-003", "C-103", OffsetDateTime.parse("2026-12-16T10:03:00+09:00"))
		);

		for (CargoArrivedEvent event : events) {
			kafkaTemplate.send(Part4KafkaConfig.TOPIC_BLOCKING, event.cargoId(), event).get();
			kafkaTemplate.send(Part4KafkaConfig.TOPIC_NONBLOCKING, event.cargoId(), event).get();
		}

		await().atMost(Duration.ofSeconds(20)).untilAsserted(() -> {
			assertThat(consumers.getBlockingCompletedOrder()).containsExactly("evt-001", "evt-002", "evt-003");
			assertThat(consumers.getNonBlockingCompletedOrder()).containsExactly("evt-001", "evt-003", "evt-002");
		});

		System.out.println();
		System.out.println("==========================================================================");
		System.out.println(" [Part 4 - 실험 1] 일시 장애(evt-002) 투입 시 정상 화물(evt-003) 처리 순서 비교");
		System.out.println(" +--------------------------------+--------------------------------------+");
		System.out.println(" | 재시도 방식                    | 실제 처리 완료 순서                  |");
		System.out.println(" +--------------------------------+--------------------------------------+");
		System.out.printf(" | Blocking Retry (제자리 재시도) | %-36s |%n",
				String.join(" -> ", consumers.getBlockingCompletedOrder()));
		System.out.printf(" | Non-blocking @RetryableTopic   | %-36s |%n",
				String.join(" -> ", consumers.getNonBlockingCompletedOrder()));
		System.out.println(" +--------------------------------+--------------------------------------+");
		System.out.println();
	}

	@Test
	@DisplayName("영구 오류(독약 메시지: 필수 cargoId 누락)는 재시도 없이 바로 DLT 토픽으로 격리된다")
	void permanentInvalidEventSkipsRetryAndGoesDirectlyToDlt() throws Exception {
		CargoArrivedEvent poison = CargoArrivedEvent.arrived(
				"evt-poison", "", OffsetDateTime.parse("2026-12-16T10:04:00+09:00"));

		kafkaTemplate.send(Part4KafkaConfig.TOPIC_NONBLOCKING, "poison-key", poison).get();

		await().atMost(Duration.ofSeconds(15)).untilAsserted(() -> {
			assertThat(consumers.getDltReceived())
					.containsExactly(Part4KafkaConfig.TOPIC_NONBLOCKING + "-dlt:evt-poison");
			assertThat(consumers.getNonBlockingAttempts("evt-poison")).isEqualTo(1);
		});

		System.out.println();
		System.out.println("==========================================================================");
		System.out.println(" [Part 4 - 실험 2] 영구 오류(독약 메시지) DLT 즉시 격리 확인");
		System.out.println(" -> evt-poison 시도 횟수: " + consumers.getNonBlockingAttempts("evt-poison") + "회 (Retry Topic 건너뜀)");
		System.out.println(" -> DLT 수신 결과: " + consumers.getDltReceived());
		System.out.println("==========================================================================");
		System.out.println();
	}
}
