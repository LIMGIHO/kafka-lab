package com.example.kafkalab.part4;

import com.example.kafkalab.part1.CargoArrivedEvent;
import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.listener.ContainerProperties;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.util.backoff.FixedBackOff;

@Configuration
public class Part4KafkaConfig {

	public static final String TOPIC_BLOCKING = "cargo.events.part4.blocking";
	public static final String TOPIC_NONBLOCKING = "cargo.events.part4.nonblocking";
	public static final String GROUP_BLOCKING = "cargo-stats-part4-blocking";
	public static final String GROUP_NONBLOCKING = "cargo-stats-part4-nonblocking";

	@Bean
	public NewTopic part4BlockingTopic() {
		return TopicBuilder.name(TOPIC_BLOCKING)
				.partitions(1)
				.replicas(1)
				.build();
	}

	@Bean
	public NewTopic part4NonBlockingTopic() {
		return TopicBuilder.name(TOPIC_NONBLOCKING)
				.partitions(1)
				.replicas(1)
				.build();
	}

	/**
	 * 블로킹 재시도 비교용 컨테이너 팩토리:
	 * 제자리에서 400ms 간격으로 최대 2회 재시도(총 3회 시도)한다.
	 */
	@Bean
	public ConcurrentKafkaListenerContainerFactory<String, CargoArrivedEvent> part4BlockingFactory(
			ConsumerFactory<String, CargoArrivedEvent> consumerFactory
	) {
		ConcurrentKafkaListenerContainerFactory<String, CargoArrivedEvent> factory =
				new ConcurrentKafkaListenerContainerFactory<>();
		factory.setConsumerFactory(consumerFactory);
		factory.getContainerProperties().setAckMode(ContainerProperties.AckMode.RECORD);
		DefaultErrorHandler errorHandler = new DefaultErrorHandler(new FixedBackOff(400L, 2L));
		errorHandler.addNotRetryableExceptions(PermanentInvalidEventException.class);
		factory.setCommonErrorHandler(errorHandler);
		return factory;
	}
}
