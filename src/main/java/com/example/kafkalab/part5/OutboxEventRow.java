package com.example.kafkalab.part5;

import java.time.OffsetDateTime;

public record OutboxEventRow(
		long id,
		String eventId,
		String eventType,
		String cargoId,
		OffsetDateTime occurredAt,
		String status
) {
}
