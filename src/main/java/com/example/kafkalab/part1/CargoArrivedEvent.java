package com.example.kafkalab.part1;

import java.time.OffsetDateTime;

/**
 * 화물 도착 이벤트.
 * eventId는 도착 이벤트를, cargoId는 화물을 식별하며,
 * occurredAt은 메시지 수신 시각과 구분되는 실제 도착 시각을 나타낸다.
 */
public record CargoArrivedEvent(
		String eventId,
		String type,
		String cargoId,
		OffsetDateTime occurredAt
) {
	public static CargoArrivedEvent arrived(String eventId, String cargoId, OffsetDateTime occurredAt) {
		return new CargoArrivedEvent(eventId, "CargoArrived", cargoId, occurredAt);
	}
}
