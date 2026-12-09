package com.example.kafkalab.part1;

import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

import java.util.concurrent.ExecutionException;

@Component
public class CargoEventProducer {

	private final KafkaTemplate<String, CargoArrivedEvent> kafkaTemplate;

	public CargoEventProducer(KafkaTemplate<String, CargoArrivedEvent> kafkaTemplate) {
		this.kafkaTemplate = kafkaTemplate;
	}

	/**
	 * 화물 도착 이벤트를 cargo.events 토픽에 1회 발행한다.
	 * 누가 소비할지 알지 못한 채 이벤트만 남긴다.
	 */
	public void publish(CargoArrivedEvent event) {
		try {
			kafkaTemplate.send(CargoKafkaConfig.TOPIC_CARGO_EVENTS, event.cargoId(), event).get();
		} catch (InterruptedException e) {
			Thread.currentThread().interrupt();
			throw new IllegalStateException("이벤트 발행 중 인터럽트 발생: " + event.eventId(), e);
		} catch (ExecutionException e) {
			throw new IllegalStateException("이벤트 발행 실패: " + event.eventId(), e);
		}
	}
}
