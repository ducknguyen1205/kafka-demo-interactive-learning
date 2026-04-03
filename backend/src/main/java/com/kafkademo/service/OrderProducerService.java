package com.kafkademo.service;

import com.kafkademo.dto.KafkaEvent;
import com.kafkademo.dto.ProduceRequest;
import com.kafkademo.model.Order;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Service;

import java.math.BigDecimal;
import java.util.concurrent.atomic.AtomicBoolean;

@Service
public class OrderProducerService {

    private static final Logger log = LoggerFactory.getLogger(OrderProducerService.class);

    private final KafkaTemplate<String, Object> idempotentTemplate;
    private final KafkaTemplate<String, Object> nonIdempotentTemplate;
    private final WebSocketBroadcastService broadcast;

    @Value("${kafka.topic.orders}")
    private String ordersTopic;

    private final AtomicBoolean idempotentMode = new AtomicBoolean(true);

    public OrderProducerService(
            KafkaTemplate<String, Object> kafkaTemplate,
            @Qualifier("nonIdempotentKafkaTemplate") KafkaTemplate<String, Object> nonIdempotentTemplate,
            WebSocketBroadcastService broadcast) {
        this.idempotentTemplate = kafkaTemplate;
        this.nonIdempotentTemplate = nonIdempotentTemplate;
        this.broadcast = broadcast;
    }

    public void produce(ProduceRequest request) {
        Order order = new Order();
        order.setCustomerId(request.getCustomerId());
        order.setProduct(request.getProduct());
        order.setAmount(request.getAmount() != null ? request.getAmount() : BigDecimal.ONE);

        KafkaTemplate<String, Object> template = idempotentMode.get()
                ? idempotentTemplate : nonIdempotentTemplate;

        // Key = customerId so same customer always lands on the same partition
        template.send(ordersTopic, order.getCustomerId(), order)
                .whenComplete((result, ex) -> {
                    if (ex != null) {
                        log.error("Failed to produce order {}", order.getOrderId(), ex);
                        return;
                    }
                    broadcastProduced(order, result);
                });
    }

    private void broadcastProduced(Order order, SendResult<String, Object> result) {
        KafkaEvent event = new KafkaEvent();
        event.setType("PRODUCED");
        event.setPartition(result.getRecordMetadata().partition());
        event.setOffset(result.getRecordMetadata().offset());
        event.setKey(order.getCustomerId());
        event.setData(order);
        broadcast.broadcast(event);
    }

    public void setIdempotentMode(boolean enabled) {
        idempotentMode.set(enabled);
        log.info("Idempotent producer mode: {}", enabled);
    }
}
