package tanzu.se.springkafkademo.model;

import lombok.Data;

@Data
public class MessageRequest {
    private String topic;
    private String key;
    private String value;
}
