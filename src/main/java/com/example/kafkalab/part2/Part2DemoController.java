package com.example.kafkalab.part2;

import com.example.kafkalab.part1.CargoArrivedEvent;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.MessageListenerContainer;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.time.LocalDate;
import java.time.OffsetDateTime;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Kafka UI(http://localhost:8080)에서 2편 시나리오(Lag: 2 -> 0 재시작 복구)를
 * 단계별로 직접 눌러보기 위한 데모 API.
 */
@RestController
@RequestMapping("/part2")
public class Part2DemoController {

	private static final LocalDate DEMO_DATE = LocalDate.of(2026, 12, 9);

	private final KafkaTemplate<String, CargoArrivedEvent> kafkaTemplate;
	private final CargoDailyStatService statService;
	private final Part2StatsConsumer consumer;
	private final KafkaListenerEndpointRegistry listenerRegistry;

	public Part2DemoController(
			KafkaTemplate<String, CargoArrivedEvent> kafkaTemplate,
			CargoDailyStatService statService,
			Part2StatsConsumer consumer,
			KafkaListenerEndpointRegistry listenerRegistry
	) {
		this.kafkaTemplate = kafkaTemplate;
		this.statService = statService;
		this.consumer = consumer;
		this.listenerRegistry = listenerRegistry;
	}

	/**
	 * Step 1: 1편 종료 상태(evt-001 ~ evt-003 발행 및 소비, 책갈피 3)를 만든다.
	 */
	@PostMapping("/publish-initial")
	public Map<String, Object> publishInitial() throws Exception {
		List<CargoArrivedEvent> events = List.of(
				CargoArrivedEvent.arrived("evt-001", "C-101", OffsetDateTime.parse("2026-12-09T10:04:00+09:00")),
				CargoArrivedEvent.arrived("evt-002", "C-102", OffsetDateTime.parse("2026-12-09T10:05:00+09:00")),
				CargoArrivedEvent.arrived("evt-003", "C-103", OffsetDateTime.parse("2026-12-09T10:06:00+09:00"))
		);
		for (CargoArrivedEvent event : events) {
			kafkaTemplate.send(Part2KafkaConfig.TOPIC_PART2, event.cargoId(), event).get();
		}
		return Map.of(
				"topic", Part2KafkaConfig.TOPIC_PART2,
				"published", List.of("evt-001", "evt-002", "evt-003"),
				"nextStep", "Kafka UI(http://localhost:8080)에서 cargo-stats-part2의 오프셋 3(Lag 0)을 확인한 뒤 POST /part2/stop 을 호출하세요."
		);
	}

	/**
	 * Step 2: 통계 컨슈머(cargo-stats-part2)를 잠시 중단한다.
	 */
	@PostMapping("/stop")
	public Map<String, Object> stopStatsConsumer() {
		MessageListenerContainer container = getContainer();
		container.stop();
		return Map.of(
				"groupId", Part2KafkaConfig.GROUP_STATS_PART2,
				"running", container.isRunning(),
				"nextStep", "이제 POST /part2/publish-more 를 호출하면 중단 중에 2건이 쌓여 Kafka UI에서 Lag: 2를 볼 수 있습니다."
		);
	}

	/**
	 * Step 3: 컨슈머가 멈춘 사이 evt-004, evt-005 2건을 추가 발행한다.
	 */
	@PostMapping("/publish-more")
	public Map<String, Object> publishMore() throws Exception {
		List<CargoArrivedEvent> events = List.of(
				CargoArrivedEvent.arrived("evt-004", "C-104", OffsetDateTime.parse("2026-12-09T10:07:00+09:00")),
				CargoArrivedEvent.arrived("evt-005", "C-105", OffsetDateTime.parse("2026-12-09T10:08:00+09:00"))
		);
		for (CargoArrivedEvent event : events) {
			kafkaTemplate.send(Part2KafkaConfig.TOPIC_PART2, event.cargoId(), event).get();
		}
		return Map.of(
				"topic", Part2KafkaConfig.TOPIC_PART2,
				"published", List.of("evt-004", "evt-005"),
				"nextStep", "Kafka UI Consumers 탭에서 cargo-stats-part2의 Lag: 2를 확인한 뒤 POST /part2/start 로 재시작하세요."
		);
	}

	/**
	 * Step 4: 같은 그룹(cargo-stats-part2)을 다시 시작한다. (오프셋 3부터 2건만 이어 읽고 Lag: 0)
	 */
	@PostMapping("/start")
	public Map<String, Object> startStatsConsumer() {
		MessageListenerContainer container = getContainer();
		container.start();
		return Map.of(
				"groupId", Part2KafkaConfig.GROUP_STATS_PART2,
				"running", container.isRunning(),
				"nextStep", "Kafka UI를 새로고침해 오프셋 5(Lag: 0)와 GET /part2/status 의 통계 DB 건수(5건)를 확인하세요."
		);
	}

	/**
	 * 현재 통계 DB 건수와 소비 이력을 조회한다.
	 */
	@GetMapping("/status")
	public Map<String, Object> status() {
		MessageListenerContainer container = getContainer();
		Map<String, Object> result = new LinkedHashMap<>();
		result.put("groupId", Part2KafkaConfig.GROUP_STATS_PART2);
		result.put("running", container.isRunning());
		result.put("statsDbCount", statService.getArrivedCount(DEMO_DATE));
		result.put("consumedLog", consumer.getConsumedLog());
		return result;
	}

	private MessageListenerContainer getContainer() {
		MessageListenerContainer container = listenerRegistry.getListenerContainer(Part2StatsConsumer.LISTENER_ID);
		if (container == null) {
			throw new IllegalStateException("part2StatsListener 컨테이너를 찾을 수 없습니다.");
		}
		return container;
	}
}
