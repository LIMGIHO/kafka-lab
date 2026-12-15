package com.example.kafkalab.part3;

import com.example.kafkalab.part1.CargoArrivedEvent;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.time.OffsetDateTime;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Kafka UI(http://localhost:8080)에서 파티션 1개 + 컨슈머 2대(1대 유휴)와
 * 파티션 3개 + 컨슈머 2대(병렬 소비)를 비교하기 위한 3편 데모 API.
 */
@RestController
@RequestMapping("/part3")
public class Part3DemoController {

	private final KafkaTemplate<String, CargoArrivedEvent> kafkaTemplate;
	private final Part3PartitionConsumers consumers;

	public Part3DemoController(
			KafkaTemplate<String, CargoArrivedEvent> kafkaTemplate,
			Part3PartitionConsumers consumers
	) {
		this.kafkaTemplate = kafkaTemplate;
		this.consumers = consumers;
	}

	@PostMapping("/publish-single")
	public Map<String, Object> publishToSinglePartition() throws Exception {
		List<CargoArrivedEvent> events = sampleEvents();
		for (CargoArrivedEvent event : events) {
			kafkaTemplate.send(Part3KafkaConfig.TOPIC_SINGLE, event.cargoId(), event).get();
		}
		return Map.of(
				"topic", Part3KafkaConfig.TOPIC_SINGLE,
				"partitions", 1,
				"publishedCount", events.size(),
				"nextStep", "GET /part3/status 또는 Kafka UI Consumers 탭에서 cargo-stats-part3-single 멤버 2명 중 1명만 파티션을 맡는지 확인하세요."
		);
	}

	@PostMapping("/publish-multi")
	public Map<String, Object> publishToMultiPartition() throws Exception {
		List<CargoArrivedEvent> events = sampleEvents();
		for (CargoArrivedEvent event : events) {
			kafkaTemplate.send(Part3KafkaConfig.TOPIC_MULTI, event.cargoId(), event).get();
		}
		return Map.of(
				"topic", Part3KafkaConfig.TOPIC_MULTI,
				"partitions", 3,
				"publishedCount", events.size(),
				"nextStep", "GET /part3/status 또는 Kafka UI에서 컨슈머 2대가 파티션 0, 1, 2를 나눠 처리하는 모습을 확인하세요."
		);
	}

	@GetMapping("/status")
	public Map<String, Object> status() {
		Map<String, Object> result = new LinkedHashMap<>();
		result.put("singlePartitionTopic", Map.of(
				"topic", Part3KafkaConfig.TOPIC_SINGLE,
				"activeWorkers", consumers.getSingleConsumerLog().size(),
				"byWorker", consumers.getSingleConsumerLog()
		));
		result.put("multiPartitionTopic", Map.of(
				"topic", Part3KafkaConfig.TOPIC_MULTI,
				"activeWorkers", consumers.getMultiConsumerLog().size(),
				"byWorker", consumers.getMultiConsumerLog()
		));
		return result;
	}

	private List<CargoArrivedEvent> sampleEvents() {
		return List.of(
				CargoArrivedEvent.arrived("evt-301", "C-101", OffsetDateTime.parse("2026-12-10T10:01:00+09:00")),
				CargoArrivedEvent.arrived("evt-302", "C-102", OffsetDateTime.parse("2026-12-10T10:02:00+09:00")),
				CargoArrivedEvent.arrived("evt-303", "C-103", OffsetDateTime.parse("2026-12-10T10:03:00+09:00")),
				CargoArrivedEvent.arrived("evt-304", "C-104", OffsetDateTime.parse("2026-12-10T10:04:00+09:00")),
				CargoArrivedEvent.arrived("evt-305", "C-105", OffsetDateTime.parse("2026-12-10T10:05:00+09:00")),
				CargoArrivedEvent.arrived("evt-306", "C-106", OffsetDateTime.parse("2026-12-10T10:06:00+09:00"))
		);
	}
}
