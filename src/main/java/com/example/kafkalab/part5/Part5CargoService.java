package com.example.kafkalab.part5;

import com.example.kafkalab.part1.CargoArrivedEvent;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.OffsetDateTime;
import java.util.List;
import java.util.Map;

/**
 * 5편 Dual Write 두 사례와 Transactional Outbox 저장을 비교하기 위한 화물 서비스.
 */
@Service
public class Part5CargoService {

	private final JdbcTemplate jdbcTemplate;
	private final KafkaTemplate<String, CargoArrivedEvent> kafkaTemplate;

	public Part5CargoService(
			JdbcTemplate jdbcTemplate,
			KafkaTemplate<String, CargoArrivedEvent> kafkaTemplate
	) {
		this.jdbcTemplate = jdbcTemplate;
		this.kafkaTemplate = kafkaTemplate;
	}

	/**
	 * Dual Write 사례 1용: DB 트랜잭션만 먼저 커밋한다.
	 */
	@Transactional
	public CargoArrivedEvent markArrivedDbOnly(String eventId, String cargoId, OffsetDateTime occurredAt) {
		upsertCargoStatus(cargoId, "ARRIVED");
		return CargoArrivedEvent.arrived(eventId, cargoId, occurredAt);
	}

	/**
	 * Dual Write 사례 2용: @Transactional 안에서 Kafka 발행이 먼저 성공한 뒤 예외로 DB 롤백.
	 */
	@Transactional
	public void publishInsideTxThenRollback(String topic, String eventId, String cargoId, OffsetDateTime occurredAt) {
		upsertCargoStatus(cargoId, "ARRIVED");
		CargoArrivedEvent event = CargoArrivedEvent.arrived(eventId, cargoId, occurredAt);
		try {
			kafkaTemplate.send(topic, cargoId, event).get();
		} catch (Exception e) {
			throw new IllegalStateException("Kafka 발행 실패", e);
		}
		throw new IllegalStateException("Kafka 발행 직후 DB 커밋 단계 장애 시뮬레이션");
	}

	/**
	 * Transactional Outbox: cargos 상태 변경과 outbox_events(PENDING) INSERT를 단일 DB 트랜잭션으로 묶는다.
	 */
	@Transactional
	public void recordEventWithOutbox(
			String eventId,
			String eventType,
			String cargoId,
			String cargoStatus,
			OffsetDateTime occurredAt,
			boolean failBeforeCommit
	) {
		upsertCargoStatus(cargoId, cargoStatus);
		jdbcTemplate.update(
				"INSERT INTO outbox_events(event_id, event_type, cargo_id, occurred_at, status) VALUES (?, ?, ?, ?, 'PENDING')",
				eventId, eventType, cargoId, occurredAt
		);
		if (failBeforeCommit) {
			throw new IllegalStateException("업무 트랜잭션 커밋 전 롤백 시뮬레이션");
		}
	}

	public String findCargoStatus(String cargoId) {
		return jdbcTemplate.query(
				"SELECT status FROM cargos WHERE cargo_id = ?",
				rs -> rs.next() ? rs.getString("status") : null,
				cargoId
		);
	}

	public List<OutboxEventRow> findAllOutboxEvents() {
		return jdbcTemplate.query(
				"SELECT id, event_id, event_type, cargo_id, occurred_at, status FROM outbox_events ORDER BY id",
				(rs, rowNum) -> new OutboxEventRow(
						rs.getLong("id"),
						rs.getString("event_id"),
						rs.getString("event_type"),
						rs.getString("cargo_id"),
						rs.getObject("occurred_at", OffsetDateTime.class),
						rs.getString("status")
				)
		);
	}

	public List<Map<String, Object>> findAllCargos() {
		return jdbcTemplate.queryForList("SELECT cargo_id, status FROM cargos ORDER BY cargo_id");
	}

	@Transactional
	public void resetAll() {
		jdbcTemplate.update("DELETE FROM outbox_events");
		jdbcTemplate.update("DELETE FROM cargos");
	}

	private void upsertCargoStatus(String cargoId, String status) {
		jdbcTemplate.update(
				"INSERT INTO cargos(cargo_id, status, updated_at) VALUES (?, ?, NOW()) " +
						"ON CONFLICT (cargo_id) DO UPDATE SET status = EXCLUDED.status, updated_at = NOW()",
				cargoId, status
		);
	}
}
