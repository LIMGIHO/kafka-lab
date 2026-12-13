package com.example.kafkalab.part2;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

@Configuration
public class Part2KafkaConfig {

	public static final String TOPIC_PART2 = "cargo.events.part2";
	public static final String GROUP_STATS_PART2 = "cargo-stats-part2";

	@Bean
	public NewTopic cargoEventsPart2Topic() {
		return TopicBuilder.name(TOPIC_PART2)
				.partitions(1)
				.replicas(1)
				.build();
	}
}
