package tanzu.se.springkafkademo.model;

import lombok.AllArgsConstructor;
import lombok.Data;

@Data
@AllArgsConstructor
public class KafkaMessage {
    private String topic;
    private int partition;
    private long offset;
    private String key;
    private String value;
    private String timestamp;
}
