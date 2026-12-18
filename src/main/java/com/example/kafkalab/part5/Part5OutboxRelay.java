package com.example.kafkalab.part5;

import com.example.kafkalab.part1.CargoArrivedEvent;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

import java.time.OffsetDateTime;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.function.Predicate;

/**
 * 단일 인스턴스를 가정한 Polling 릴레이.
 * - ORDER BY id 순으로 PENDING 이벤트를 조회하고, send().get()으로 브로커 확인을 받은 뒤 PUBLISHED로 갱신한다.
 * - 같은 cargoId의 앞선 이벤트 발행이 실패하면, 해당 cargoId의 후속 PENDING 이벤트 발행도 보류해 순서를 지킨다.
 */
@Component
public class Part5OutboxRelay {

	private final JdbcTemplate jdbcTemplate;
	private final KafkaTemplate<String, CargoArrivedEvent> kafkaTemplate;

	public Part5OutboxRelay(
			JdbcTemplate jdbcTemplate,
			KafkaTemplate<String, CargoArrivedEvent> kafkaTemplate
	) {
		this.jdbcTemplate = jdbcTemplate;
		this.kafkaTemplate = kafkaTemplate;
	}

	public int publishPending(String topic) {
		return publishPending(topic, row -> false, row -> false);
	}

	/**
	 * @param failSendPredicate         특정 이벤트의 브로커 발행 실패를 시뮬레이션
	 * @param crashBeforeMarkPublished  Kafka 발행 성공 직후 PUBLISHED 갱신 전 크래시를 시뮬레이션
	 */
	public int publishPending(
			String topic,
			Predicate<OutboxEventRow> failSendPredicate,
			Predicate<OutboxEventRow> crashBeforeMarkPublished
	) {
		List<OutboxEventRow> pending = jdbcTemplate.query(
				"SELECT id, event_id, event_type, cargo_id, occurred_at, status " +
						"FROM outbox_events WHERE status = 'PENDING' ORDER BY id",
				(rs, rowNum) -> new OutboxEventRow(
						rs.getLong("id"),
						rs.getString("event_id"),
						rs.getString("event_type"),
						rs.getString("cargo_id"),
						rs.getObject("occurred_at", OffsetDateTime.class),
						rs.getString("status")
				)
		);

		Set<String> blockedCargoIds = new HashSet<>();
		int publishedCount = 0;

		for (OutboxEventRow row : pending) {
			if (blockedCargoIds.contains(row.cargoId())) {
				// 같은 cargoId의 앞선 이벤트가 실패해 PENDING으로 남아 있으므로 후속 이벤트 발행 보류
				continue;
			}
			if (failSendPredicate.test(row)) {
				blockedCargoIds.add(row.cargoId());
				continue;
			}

			CargoArrivedEvent event = new CargoArrivedEvent(
					row.eventId(), row.eventType(), row.cargoId(), row.occurredAt());
			try {
				kafkaTemplate.send(topic, row.cargoId(), event).get();
			} catch (Exception e) {
				blockedCargoIds.add(row.cargoId());
				continue;
			}

			if (crashBeforeMarkPublished.test(row)) {
				// 브로커 발행은 끝났지만 PUBLISHED 갱신 직전에 릴레이가 중단된 상황 시뮬레이션
				return publishedCount;
			}

			jdbcTemplate.update(
					"UPDATE outbox_events SET status = 'PUBLISHED', published_at = NOW() WHERE id = ?",
					row.id()
			);
			publishedCount++;
		}
		return publishedCount;
	}
}
