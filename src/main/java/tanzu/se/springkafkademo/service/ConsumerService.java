package tanzu.se.springkafkademo.service;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;
import tanzu.se.springkafkademo.model.KafkaMessage;

import java.io.IOException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedList;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

@Service
public class ConsumerService {

    private static final int MAX_MESSAGES = 50;

    private final CopyOnWriteArrayList<SseEmitter> emitters = new CopyOnWriteArrayList<>();
    private final LinkedList<KafkaMessage> recentMessages = new LinkedList<>();

    /**
     * Subscribes a new SSE client. Immediately replays buffered messages so the
     * browser doesn't start with an empty list when the tab is first opened.
     */
    public SseEmitter subscribe() {
        SseEmitter emitter = new SseEmitter(0L); // no timeout — browser reconnects on error

        synchronized (recentMessages) {
            for (KafkaMessage msg : recentMessages) {
                try {
                    emitter.send(SseEmitter.event().name("message").data(msg));
                } catch (IOException e) {
                    return emitter; // client already gone
                }
            }
        }

        emitters.add(emitter);
        emitter.onCompletion(() -> emitters.remove(emitter));
        emitter.onTimeout(() -> emitters.remove(emitter));
        emitter.onError(e -> emitters.remove(emitter));
        return emitter;
    }

    @KafkaListener(topics = "demo-messages", groupId = "demo-ui-consumer")
    public void onMessage(ConsumerRecord<String, String> record) {
        KafkaMessage msg = new KafkaMessage(
                record.topic(),
                record.partition(),
                record.offset(),
                record.key(),
                record.value(),
                Instant.ofEpochMilli(record.timestamp()).toString()
        );

        synchronized (recentMessages) {
            recentMessages.addLast(msg);
            if (recentMessages.size() > MAX_MESSAGES) {
                recentMessages.removeFirst();
            }
        }

        List<SseEmitter> dead = new ArrayList<>();
        for (SseEmitter emitter : emitters) {
            try {
                emitter.send(SseEmitter.event().name("message").data(msg));
            } catch (IOException e) {
                dead.add(emitter);
            }
        }
        emitters.removeAll(dead);
    }

    public List<KafkaMessage> getRecentMessages() {
        synchronized (recentMessages) {
            return new ArrayList<>(recentMessages);
        }
    }
}
