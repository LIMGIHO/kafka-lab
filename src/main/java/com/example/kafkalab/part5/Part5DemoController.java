package com.example.kafkalab.part5;

import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.time.OffsetDateTime;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Kafka UI(http://localhost:8080)와 PostgreSQL 아웃박스 테이블을 함께 확인하기 위한 5편 데모 API.
 */
@RestController
@RequestMapping("/part5")
public class Part5DemoController {

	private final Part5CargoService cargoService;
	private final Part5OutboxRelay relay;

	public Part5DemoController(Part5CargoService cargoService, Part5OutboxRelay relay) {
		this.cargoService = cargoService;
		this.relay = relay;
	}

	@PostMapping("/arrive-outbox")
	public Map<String, Object> arriveWithOutbox() {
		cargoService.recordEventWithOutbox(
				"evt-501", "CargoArrived", "C-501", "ARRIVED",
				OffsetDateTime.parse("2026-12-18T10:00:00+09:00"), false
		);
		return Map.of(
				"cargoId", "C-501",
				"outboxStatus", "PENDING",
				"nextStep", "GET /part5/status 에서 PENDING을 확인한 뒤 POST /part5/relay 를 호출해 Kafka 발행을 실행하세요."
		);
	}

	@PostMapping("/relay")
	public Map<String, Object> runRelay() {
		int published = relay.publishPending(Part5KafkaConfig.TOPIC_PART5);
		return Map.of(
				"topic", Part5KafkaConfig.TOPIC_PART5,
				"publishedCount", published,
				"nextStep", "Kafka UI(http://localhost:8080)의 cargo.events.part5 토픽과 GET /part5/status 의 PUBLISHED 상태를 확인하세요."
		);
	}

	@GetMapping("/status")
	public Map<String, Object> status() {
		Map<String, Object> result = new LinkedHashMap<>();
		result.put("cargos", cargoService.findAllCargos());
		result.put("outboxEvents", cargoService.findAllOutboxEvents());
		return result;
	}

	@PostMapping("/reset")
	public Map<String, Object> reset() {
		cargoService.resetAll();
		return Map.of("reset", true);
	}
}
