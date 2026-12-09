package com.example.kafkalab.part1;

import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.listener.MessageListenerContainer;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.time.OffsetDateTime;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Kafka UI(http://localhost:8080)와 함께 단계별로 동작을 눈으로 확인하기 위한 데모 API.
 */
@RestController
@RequestMapping("/part1")
public class Part1DemoController {

	private final CargoEventProducer producer;
	private final CargoNotifyConsumer notifyConsumer;
	private final CargoStatsConsumer statsConsumer;
	private final KafkaListenerEndpointRegistry listenerRegistry;

	public Part1DemoController(
			CargoEventProducer producer,
			CargoNotifyConsumer notifyConsumer,
			CargoStatsConsumer statsConsumer,
			KafkaListenerEndpointRegistry listenerRegistry
	) {
		this.producer = producer;
		this.notifyConsumer = notifyConsumer;
		this.statsConsumer = statsConsumer;
		this.listenerRegistry = listenerRegistry;
	}

	/**
	 * Step 1: 화물 도착 이벤트 3건을 cargo.events 토픽에 1회 발행한다.
	 */
	@PostMapping("/publish")
	public Map<String, Object> publishSampleEvents() {
		List<CargoArrivedEvent> events = List.of(
				CargoArrivedEvent.arrived("evt-001", "C-101", OffsetDateTime.parse("2026-12-09T10:04:00+09:00")),
				CargoArrivedEvent.arrived("evt-002", "C-102", OffsetDateTime.parse("2026-12-09T10:05:00+09:00")),
				CargoArrivedEvent.arrived("evt-003", "C-103", OffsetDateTime.parse("2026-12-09T10:06:00+09:00"))
		);
		events.forEach(producer::publish);

		return Map.of(
				"topic", CargoKafkaConfig.TOPIC_CARGO_EVENTS,
				"publishedCount", events.size(),
				"events", events,
				"nextStep", "Kafka UI(http://localhost:8080)에서 cargo.events 토픽과 cargo-notify 그룹을 확인한 뒤 POST /part1/stats/start 를 호출하세요."
		);
	}

	/**
	 * Step 2: 새 이벤트 발행 없이, 뒤늦게 통계 컨슈머 그룹(cargo-stats)만 기동한다.
	 */
	@PostMapping("/stats/start")
	public Map<String, Object> startStatsGroup() {
		MessageListenerContainer container = listenerRegistry.getListenerContainer(CargoStatsConsumer.LISTENER_ID);
		if (container == null) {
			throw new IllegalStateException("cargoStatsListener 컨테이너를 찾을 수 없습니다.");
		}
		boolean startedNow = false;
		if (!container.isRunning()) {
			container.start();
			startedNow = true;
		}
		return Map.of(
				"groupId", CargoKafkaConfig.GROUP_STATS,
				"startedNow", startedNow,
				"running", container.isRunning(),
				"nextStep", "Kafka UI(http://localhost:8080)의 Consumers 탭을 새로고침해 cargo-stats 그룹이 오프셋 0부터 3건을 읽었는지 확인하세요."
		);
	}

	/**
	 * 현재 두 컨슈머 그룹의 소비 상태를 조회한다.
	 */
	@GetMapping("/status")
	public Map<String, Object> status() {
		MessageListenerContainer statsContainer = listenerRegistry.getListenerContainer(CargoStatsConsumer.LISTENER_ID);
		Map<String, Object> result = new LinkedHashMap<>();
		result.put("cargoNotify", Map.of(
				"groupId", CargoKafkaConfig.GROUP_NOTIFY,
				"consumedCount", notifyConsumer.getReceived().size(),
				"records", notifyConsumer.getReceived()
		));
		result.put("cargoStats", Map.of(
				"groupId", CargoKafkaConfig.GROUP_STATS,
				"running", statsContainer != null && statsContainer.isRunning(),
				"arrivedCount", statsConsumer.getArrivedCount(),
				"records", statsConsumer.getReceived()
		));
		return result;
	}
}
