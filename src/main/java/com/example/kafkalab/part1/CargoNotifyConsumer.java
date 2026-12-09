package com.example.kafkalab.part1;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

@Component
public class CargoNotifyConsumer {

	public static final String LISTENER_ID = "cargoNotifyListener";

	private final List<ConsumedRecord> received = new CopyOnWriteArrayList<>();

	@KafkaListener(
			id = LISTENER_ID,
			topics = CargoKafkaConfig.TOPIC_CARGO_EVENTS,
			groupId = CargoKafkaConfig.GROUP_NOTIFY
	)
	public void onCargoArrived(ConsumerRecord<String, CargoArrivedEvent> record) {
		received.add(new ConsumedRecord(record.offset(), record.value()));
	}

	public List<ConsumedRecord> getReceived() {
		return List.copyOf(received);
	}

	public void clear() {
		received.clear();
	}

	public record ConsumedRecord(long offset, CargoArrivedEvent event) {
	}
}
