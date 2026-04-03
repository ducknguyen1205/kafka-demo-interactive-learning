package com.kafkademo.controller;

import com.kafkademo.model.Order;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.ResponseEntity;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.web.bind.annotation.*;

@RestController
@RequestMapping("/api/metrics")
@CrossOrigin(origins = {"http://localhost:3000", "http://localhost:5173"})
public class MetricsController {

    private final KafkaTemplate<String, Object> kafkaTemplate;

    @Value("${kafka.topic.orders}")
    private String ordersTopic;

    public MetricsController(KafkaTemplate<String, Object> kafkaTemplate) {
        this.kafkaTemplate = kafkaTemplate;
    }

    /**
     * Replay a DLT message back to the main orders topic.
     * The frontend accumulates DLT messages from the WebSocket and calls this endpoint
     * for each message the user wants to replay.
     */
    @PostMapping("/replay-dlt")
    public ResponseEntity<Void> replayDlt(@RequestBody Order order) {
        order.setStatus("PENDING");
        kafkaTemplate.send(ordersTopic, order.getCustomerId(), order);
        return ResponseEntity.accepted().build();
    }
}
