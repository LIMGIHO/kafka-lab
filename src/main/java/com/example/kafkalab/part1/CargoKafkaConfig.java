package com.example.kafkalab.part1;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

@Configuration
public class CargoKafkaConfig {

	public static final String TOPIC_CARGO_EVENTS = "cargo.events";
	public static final String GROUP_NOTIFY = "cargo-notify";
	public static final String GROUP_STATS = "cargo-stats";

	@Bean
	public NewTopic cargoEventsTopic() {
		return TopicBuilder.name(TOPIC_CARGO_EVENTS)
				.partitions(1)
				.replicas(1)
				.build();
	}
}
