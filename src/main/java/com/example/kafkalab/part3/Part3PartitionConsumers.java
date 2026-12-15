package com.example.kafkalab.part3;

import com.example.kafkalab.part1.CargoArrivedEvent;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;

/**
 * Kafka UI(http://localhost:8080)에서 파티션 1개 vs 3개일 때
 * 컨슈머 2대(concurrency = "2")의 분배 차이를 직접 확인하기 위한 3편 데모 컨슈머.
 */
@Component
public class Part3PartitionConsumers {

	private final Map<String, List<String>> singleConsumerLog = new ConcurrentHashMap<>();
	private final Map<String, List<String>> multiConsumerLog = new ConcurrentHashMap<>();

	@KafkaListener(
			id = "part3SingleListener",
			topics = Part3KafkaConfig.TOPIC_SINGLE,
			groupId = Part3KafkaConfig.GROUP_SINGLE,
			concurrency = "2"
	)
	public void onSinglePartition(ConsumerRecord<String, CargoArrivedEvent> record) {
		String worker = Thread.currentThread().getName();
		singleConsumerLog
				.computeIfAbsent(worker, k -> new CopyOnWriteArrayList<>())
				.add(String.format("P%d:%s(%s)", record.partition(), record.key(), record.value().eventId()));
	}

	@KafkaListener(
			id = "part3MultiListener",
			topics = Part3KafkaConfig.TOPIC_MULTI,
			groupId = Part3KafkaConfig.GROUP_MULTI,
			concurrency = "2"
	)
	public void onMultiPartition(ConsumerRecord<String, CargoArrivedEvent> record) {
		String worker = Thread.currentThread().getName();
		multiConsumerLog
				.computeIfAbsent(worker, k -> new CopyOnWriteArrayList<>())
				.add(String.format("P%d:%s(%s)", record.partition(), record.key(), record.value().eventId()));
	}

	public Map<String, List<String>> getSingleConsumerLog() {
		return singleConsumerLog;
	}

	public Map<String, List<String>> getMultiConsumerLog() {
		return multiConsumerLog;
	}
}
