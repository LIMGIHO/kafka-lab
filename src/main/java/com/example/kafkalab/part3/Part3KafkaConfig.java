package com.example.kafkalab.part3;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

@Configuration
public class Part3KafkaConfig {

	public static final String TOPIC_SINGLE = "cargo.events.part3.single";
	public static final String TOPIC_MULTI = "cargo.events.part3.multi";
	public static final String GROUP_SINGLE = "cargo-stats-part3-single";
	public static final String GROUP_MULTI = "cargo-stats-part3-multi";

	@Bean
	public NewTopic part3SinglePartitionTopic() {
		return TopicBuilder.name(TOPIC_SINGLE)
				.partitions(1)
				.replicas(1)
				.build();
	}

	@Bean
	public NewTopic part3MultiPartitionTopic() {
		return TopicBuilder.name(TOPIC_MULTI)
				.partitions(3)
				.replicas(1)
				.build();
	}
}
