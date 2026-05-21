package tanzu.se.springkafkademo.config;

import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.common.utils.Bytes;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.kstream.Materialized;
import org.apache.kafka.streams.state.KeyValueStore;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.annotation.EnableKafkaStreams;

import java.util.Arrays;

@Configuration
@EnableKafkaStreams
public class KafkaStreamsConfig {

    /**
     * Word Count topology:
     *   streams-input  -->  split words  -->  groupBy word  -->  count  -->  "word-counts" state store
     *                                                                     -->  streams-output topic
     *
     * The "word-counts" store is queryable via interactive queries in StreamsQueryService.
     */
    @Bean
    KStream<String, String> wordCountStream(StreamsBuilder streamsBuilder) {
        KStream<String, String> input = streamsBuilder.stream("streams-input");

        input.flatMapValues(value -> Arrays.asList(value.toLowerCase().split("\\W+")))
             .filter((key, word) -> !word.isBlank())
             .groupBy((key, word) -> word)
             .count(Materialized.<String, Long, KeyValueStore<Bytes, byte[]>>as("word-counts")
                     .withKeySerde(Serdes.String())
                     .withValueSerde(Serdes.Long()))
             .toStream()
             .to("streams-output");

        return input;
    }
}
