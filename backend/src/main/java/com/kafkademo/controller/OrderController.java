package com.kafkademo.controller;

import com.kafkademo.dto.ProduceRequest;
import com.kafkademo.dto.ScenarioControl;
import com.kafkademo.service.OrderConsumerService;
import com.kafkademo.service.OrderProducerService;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

@RestController
@RequestMapping("/api/orders")
@CrossOrigin(origins = {"http://localhost:3000", "http://localhost:5173"})
public class OrderController {

    private final OrderProducerService producer;
    private final OrderConsumerService consumer;

    public OrderController(OrderProducerService producer, OrderConsumerService consumer) {
        this.producer = producer;
        this.consumer = consumer;
    }

    @PostMapping("/produce")
    public ResponseEntity<Void> produce(@RequestBody ProduceRequest request) {
        int count = request.getCount() > 0 ? request.getCount() : 1;
        for (int i = 0; i < count; i++) {
            producer.produce(request);
        }
        return ResponseEntity.accepted().build();
    }

    @PostMapping("/control")
    public ResponseEntity<Void> control(@RequestBody ScenarioControl control) {
        if (control.getSlowMode() != null) {
            consumer.setSlowMode(control.getSlowMode());
        }
        if (control.getFailureRate() != null) {
            consumer.setFailureRate(control.getFailureRate());
        }
        if (control.getConsumerCount() != null) {
            consumer.setConsumerCount(control.getConsumerCount());
        }
        if (control.getIdempotentMode() != null) {
            producer.setIdempotentMode(control.getIdempotentMode());
        }
        return ResponseEntity.ok().build();
    }
}
