package tanzu.se.springkafkademo.service;

import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.StoreQueryParameters;
import org.apache.kafka.streams.errors.InvalidStateStoreException;
import org.apache.kafka.streams.state.KeyValueIterator;
import org.apache.kafka.streams.state.QueryableStoreTypes;
import org.apache.kafka.streams.state.ReadOnlyKeyValueStore;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.config.StreamsBuilderFactoryBean;
import org.springframework.stereotype.Service;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.stream.Collectors;

@Service
public class StreamsQueryService {

    @Autowired
    private StreamsBuilderFactoryBean factoryBean;

    /**
     * Reads the current word counts from the "word-counts" state store via interactive queries.
     * Returns an empty map if the streams app is not yet RUNNING or the store is temporarily
     * unavailable (e.g. during a rebalance).
     */
    public Map<String, Long> getWordCounts() {
        KafkaStreams streams = factoryBean.getKafkaStreams();
        if (streams == null) return Collections.emptyMap();

        KafkaStreams.State state = streams.state();
        if (state != KafkaStreams.State.RUNNING && state != KafkaStreams.State.REBALANCING) {
            return Collections.emptyMap();
        }

        try {
            ReadOnlyKeyValueStore<String, Long> store = streams.store(
                    StoreQueryParameters.fromNameAndType("word-counts", QueryableStoreTypes.keyValueStore())
            );
            Map<String, Long> counts = new LinkedHashMap<>();
            try (KeyValueIterator<String, Long> iter = store.all()) {
                iter.forEachRemaining(kv -> {
                    if (!kv.key.isBlank()) counts.put(kv.key, kv.value);
                });
            }
            // Sort by count descending so the UI shows the most frequent words first
            return counts.entrySet().stream()
                    .sorted(Map.Entry.<String, Long>comparingByValue().reversed())
                    .collect(Collectors.toMap(Map.Entry::getKey, Map.Entry::getValue,
                            (e1, e2) -> e1, LinkedHashMap::new));
        } catch (InvalidStateStoreException e) {
            return Collections.emptyMap();
        }
    }

    public String getStreamsState() {
        KafkaStreams streams = factoryBean.getKafkaStreams();
        return streams == null ? "NOT_STARTED" : streams.state().name();
    }
}
