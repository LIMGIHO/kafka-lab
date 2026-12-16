package com.example.kafkalab.part4;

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
 * Kafka UI(http://localhost:8080)에서 Blocking Retry vs Non-blocking Retry Topic + DLT를
 * 직접 비교해 보기 위한 4편 데모 API.
 */
@RestController
@RequestMapping("/part4")
public class Part4DemoController {

	private final KafkaTemplate<String, CargoArrivedEvent> kafkaTemplate;
	private final Part4RetryConsumers consumers;

	public Part4DemoController(
			KafkaTemplate<String, CargoArrivedEvent> kafkaTemplate,
			Part4RetryConsumers consumers
	) {
		this.kafkaTemplate = kafkaTemplate;
		this.consumers = consumers;
	}

	@PostMapping("/publish-blocking")
	public Map<String, Object> publishBlocking() throws Exception {
		List<CargoArrivedEvent> events = List.of(
				CargoArrivedEvent.arrived("evt-001", "C-101", OffsetDateTime.parse("2026-12-16T10:01:00+09:00")),
				CargoArrivedEvent.arrived("evt-002", "C-102", OffsetDateTime.parse("2026-12-16T10:02:00+09:00")),
				CargoArrivedEvent.arrived("evt-003", "C-103", OffsetDateTime.parse("2026-12-16T10:03:00+09:00"))
		);
		for (CargoArrivedEvent event : events) {
			kafkaTemplate.send(Part4KafkaConfig.TOPIC_BLOCKING, event.cargoId(), event).get();
		}
		return Map.of(
				"topic", Part4KafkaConfig.TOPIC_BLOCKING,
				"published", List.of("evt-001", "evt-002(2회 실패 후 성공)", "evt-003"),
				"nextStep", "GET /part4/status 에서 blockingCompletedOrder가 [evt-001, evt-002, evt-003]인지 확인하세요."
		);
	}

	@PostMapping("/publish-nonblocking")
	public Map<String, Object> publishNonBlocking() throws Exception {
		List<CargoArrivedEvent> events = List.of(
				CargoArrivedEvent.arrived("evt-001", "C-101", OffsetDateTime.parse("2026-12-16T10:01:00+09:00")),
				CargoArrivedEvent.arrived("evt-002", "C-102", OffsetDateTime.parse("2026-12-16T10:02:00+09:00")),
				CargoArrivedEvent.arrived("evt-003", "C-103", OffsetDateTime.parse("2026-12-16T10:03:00+09:00")),
				CargoArrivedEvent.arrived("evt-poison", "", OffsetDateTime.parse("2026-12-16T10:04:00+09:00"))
		);
		for (CargoArrivedEvent event : events) {
			kafkaTemplate.send(Part4KafkaConfig.TOPIC_NONBLOCKING, event.cargoId(), event).get();
		}
		return Map.of(
				"topic", Part4KafkaConfig.TOPIC_NONBLOCKING,
				"published", List.of("evt-001", "evt-002(2회 실패 후 성공)", "evt-003", "evt-poison(영구 오류 -> DLT)"),
				"nextStep", "1~2초 뒤 Kafka UI(http://localhost:8080)에서 -retry, -dlt 토픽 생성과 GET /part4/status 의 [evt-001, evt-003, evt-002] 순서를 확인하세요."
		);
	}

	@PostMapping("/reset")
	public Map<String, Object> reset() {
		consumers.clear();
		return Map.of("reset", true);
	}

	@GetMapping("/status")
	public Map<String, Object> status() {
		Map<String, Object> result = new LinkedHashMap<>();
		result.put("blockingCompletedOrder", consumers.getBlockingCompletedOrder());
		result.put("nonBlockingCompletedOrder", consumers.getNonBlockingCompletedOrder());
		result.put("dltReceived", consumers.getDltReceived());
		return result;
	}
}
