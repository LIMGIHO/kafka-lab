package com.example.kafkalab.part1;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * 나중에 새로 추가되는 통계 서비스를 시뮬레이션하기 위해 autoStartup = "false"로 둔다.
 * 테스트에서 알림 그룹이 먼저 소비를 마친 뒤, 이 리스너를 동적으로 기동한다.
 */
@Component
public class CargoStatsConsumer {

	public static final String LISTENER_ID = "cargoStatsListener";

	private final List<ConsumedRecord> received = new CopyOnWriteArrayList<>();
	private final AtomicInteger arrivedCount = new AtomicInteger(0);

	@KafkaListener(
			id = LISTENER_ID,
			topics = CargoKafkaConfig.TOPIC_CARGO_EVENTS,
			groupId = CargoKafkaConfig.GROUP_STATS,
			autoStartup = "false"
	)
	public void onCargoArrived(ConsumerRecord<String, CargoArrivedEvent> record) {
		received.add(new ConsumedRecord(record.offset(), record.value()));
		arrivedCount.incrementAndGet();
	}

	public List<ConsumedRecord> getReceived() {
		return List.copyOf(received);
	}

	public int getArrivedCount() {
		return arrivedCount.get();
	}

	public void clear() {
		received.clear();
		arrivedCount.set(0);
	}

	public record ConsumedRecord(long offset, CargoArrivedEvent event) {
	}
}
