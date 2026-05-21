package tanzu.se.springkafkademo.controller;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;
import tanzu.se.springkafkademo.model.KafkaMessage;
import tanzu.se.springkafkademo.model.MessageRequest;
import tanzu.se.springkafkademo.service.ConsumerService;
import tanzu.se.springkafkademo.service.ProducerService;
import tanzu.se.springkafkademo.service.StreamsQueryService;

import java.util.List;
import java.util.Map;

@RestController
@RequestMapping("/api")
class KafkaDemoController {

    @Autowired private ProducerService producerService;
    @Autowired private ConsumerService consumerService;
    @Autowired private StreamsQueryService streamsQueryService;

    @PostMapping("/messages")
    ResponseEntity<Void> sendMessage(@RequestBody MessageRequest request) {
        producerService.send(request.getTopic(), request.getKey(), request.getValue());
        return ResponseEntity.ok().build();
    }

    @GetMapping(value = "/consumer/stream", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    SseEmitter streamMessages() {
        return consumerService.subscribe();
    }

    @GetMapping("/consumer/messages")
    List<KafkaMessage> getRecentMessages() {
        return consumerService.getRecentMessages();
    }

    @PostMapping("/streams/send")
    ResponseEntity<Void> sendToStreams(@RequestBody Map<String, String> body) {
        producerService.send("streams-input", null, body.get("sentence"));
        return ResponseEntity.ok().build();
    }

    @GetMapping("/streams/wordcounts")
    Map<String, Long> getWordCounts() {
        return streamsQueryService.getWordCounts();
    }

    @GetMapping("/streams/state")
    Map<String, String> getStreamsState() {
        return Map.of("state", streamsQueryService.getStreamsState());
    }
}
