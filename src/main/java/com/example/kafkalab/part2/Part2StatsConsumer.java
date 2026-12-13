package com.example.kafkalab.part2;

import com.example.kafkalab.part1.CargoArrivedEvent;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

/**
 * Kafka UI(http://localhost:8080)에서 Lag 증가(0 -> 2)와 재시작 후 해소(2 -> 0)를
 * 직접 눈으로 확인하기 위한 2편 데모 컨슈머.
 */
@Component
public class Part2StatsConsumer {

	public static final String LISTENER_ID = "part2StatsListener";

	private final CargoDailyStatService statService;
	private final List<String> consumedLog = new CopyOnWriteArrayList<>();

	public Part2StatsConsumer(CargoDailyStatService statService) {
		this.statService = statService;
	}

	@KafkaListener(
			id = LISTENER_ID,
			topics = Part2KafkaConfig.TOPIC_PART2,
			groupId = Part2KafkaConfig.GROUP_STATS_PART2
	)
	public void onCargoArrived(ConsumerRecord<String, CargoArrivedEvent> record) {
		boolean applied = statService.applyIdempotent(record.value());
		consumedLog.add(String.format("offset=%d, eventId=%s, applied=%s",
				record.offset(), record.value().eventId(), applied));
	}

	public List<String> getConsumedLog() {
		return List.copyOf(consumedLog);
	}
}
