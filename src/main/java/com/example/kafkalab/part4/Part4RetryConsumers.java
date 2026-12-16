package com.example.kafkalab.part4;

import com.example.kafkalab.part1.CargoArrivedEvent;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.BackOff;
import org.springframework.kafka.annotation.DltHandler;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.annotation.RetryableTopic;
import org.springframework.kafka.retrytopic.SameIntervalTopicReuseStrategy;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.stereotype.Component;

import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * 4편 비교용 컨슈머:
 * 1) Blocking Retry (제자리 재시도) -> evt-003이 evt-002 복구까지 대기
 * 2) Non-blocking @RetryableTopic (SINGLE_TOPIC) -> evt-003 즉시 처리, 영구 오류는 바로 DLT 격리
 */
@Component
public class Part4RetryConsumers {

	private final List<String> blockingCompletedOrder = new CopyOnWriteArrayList<>();
	private final Map<String, AtomicInteger> blockingAttempts = new ConcurrentHashMap<>();

	private final List<String> nonBlockingCompletedOrder = new CopyOnWriteArrayList<>();
	private final Map<String, AtomicInteger> nonBlockingAttempts = new ConcurrentHashMap<>();
	private final List<String> dltReceived = new CopyOnWriteArrayList<>();

	@KafkaListener(
			id = "part4BlockingListener",
			topics = Part4KafkaConfig.TOPIC_BLOCKING,
			groupId = Part4KafkaConfig.GROUP_BLOCKING,
			containerFactory = "part4BlockingFactory"
	)
	public void onBlocking(ConsumerRecord<String, CargoArrivedEvent> record) {
		CargoArrivedEvent event = record.value();
		handleEvent(event, blockingAttempts, blockingCompletedOrder);
	}

	@RetryableTopic(
			attempts = "3",
			backOff = @BackOff(delay = 500),
			sameIntervalTopicReuseStrategy = SameIntervalTopicReuseStrategy.SINGLE_TOPIC,
			numPartitions = "1",
			replicationFactor = "1",
			exclude = {PermanentInvalidEventException.class}
	)
	@KafkaListener(
			id = "part4NonBlockingListener",
			topics = Part4KafkaConfig.TOPIC_NONBLOCKING,
			groupId = Part4KafkaConfig.GROUP_NONBLOCKING
	)
	public void onNonBlocking(ConsumerRecord<String, CargoArrivedEvent> record) {
		CargoArrivedEvent event = record.value();
		handleEvent(event, nonBlockingAttempts, nonBlockingCompletedOrder);
	}

	@DltHandler
	public void onDlt(
			CargoArrivedEvent event,
			@Header(KafkaHeaders.RECEIVED_TOPIC) String dltTopic
	) {
		dltReceived.add(dltTopic + ":" + event.eventId());
	}

	private void handleEvent(
			CargoArrivedEvent event,
			Map<String, AtomicInteger> attemptMap,
			List<String> completedOrder
	) {
		int attempt = attemptMap.computeIfAbsent(event.eventId(), k -> new AtomicInteger(0)).incrementAndGet();

		// 영구 오류(독약 메시지): cargoId가 비어 있으면 재시도해도 성공할 수 없음
		if (event.cargoId() == null || event.cargoId().isBlank()) {
			throw new PermanentInvalidEventException("필수 cargoId 누락: " + event.eventId());
		}

		// 일시 장애 시뮬레이션: evt-002는 처음 2회 타임아웃, 3회차에 성공
		if (event.eventId().startsWith("evt-002") && attempt <= 2) {
			throw new TransientExternalException("외부 연동 일시 타임아웃 (" + attempt + "회차): " + event.eventId());
		}

		completedOrder.add(event.eventId());
	}

	public List<String> getBlockingCompletedOrder() {
		return List.copyOf(blockingCompletedOrder);
	}

	public List<String> getNonBlockingCompletedOrder() {
		return List.copyOf(nonBlockingCompletedOrder);
	}

	public List<String> getDltReceived() {
		return List.copyOf(dltReceived);
	}

	public int getNonBlockingAttempts(String eventId) {
		AtomicInteger counter = nonBlockingAttempts.get(eventId);
		return counter == null ? 0 : counter.get();
	}

	public void clear() {
		blockingCompletedOrder.clear();
		blockingAttempts.clear();
		nonBlockingCompletedOrder.clear();
		nonBlockingAttempts.clear();
		dltReceived.clear();
	}
}
