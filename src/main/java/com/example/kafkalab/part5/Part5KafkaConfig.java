package com.example.kafkalab.part5;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

@Configuration
public class Part5KafkaConfig {

	public static final String TOPIC_PART5 = "cargo.events.part5";

	@Bean
	public NewTopic part5OutboxTopic() {
		return TopicBuilder.name(TOPIC_PART5)
				.partitions(1)
				.replicas(1)
				.build();
	}
}
