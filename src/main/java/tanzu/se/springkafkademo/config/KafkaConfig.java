package tanzu.se.springkafkademo.config;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

@Configuration
public class KafkaConfig {

    @Bean
    public NewTopic demoMessagesTopic() {
        return TopicBuilder.name("demo-messages")
                .partitions(3)
                .replicas(1)
                .build();
    }

    @Bean
    public NewTopic streamsInputTopic() {
        return TopicBuilder.name("streams-input")
                .partitions(3)
                .replicas(1)
                .build();
    }

    @Bean
    public NewTopic streamsOutputTopic() {
        return TopicBuilder.name("streams-output")
                .partitions(3)
                .replicas(1)
                .build();
    }
}
