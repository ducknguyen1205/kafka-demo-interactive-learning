package com.kafkademo.service;

import com.kafkademo.dto.KafkaEvent;
import com.kafkademo.model.Order;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.listener.ConcurrentMessageListenerContainer;
import org.springframework.kafka.listener.MessageListenerContainer;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Service;

@Service
public class OrderConsumerService {

    private static final Logger log = LoggerFactory.getLogger(OrderConsumerService.class);
    private static final String CONTAINER_ID = "order-processor-container";

    private final WebSocketBroadcastService broadcast;
    private final KafkaListenerEndpointRegistry registry;

    // Scenario 3: slow consumer — causes lag to build
    private volatile boolean slowMode = false;

    // Scenario 4: failure injection — triggers DefaultErrorHandler retry + DLT
    private volatile double failureRate = 0.0;

    public OrderConsumerService(WebSocketBroadcastService broadcast,
                                KafkaListenerEndpointRegistry registry) {
        this.broadcast = broadcast;
        this.registry = registry;
    }

    @KafkaListener(
        id = CONTAINER_ID,
        topics = "${kafka.topic.orders}",
        groupId = "order-processors",
        containerFactory = "kafkaListenerContainerFactory"
    )
    public void consume(ConsumerRecord<String, Order> record, Acknowledgment ack) {
        long start = System.currentTimeMillis();
        try {
            if (slowMode) {
                // Scenario 3: simulate a slow consumer so lag visibly grows
                Thread.sleep(2000);
            }

            if (Math.random() < failureRate) {
                // Scenario 4: inject failure — propagates to DefaultErrorHandler
                throw new ProcessingException("Injected failure for partition "
                        + record.partition() + " offset " + record.offset());
            }

            Order order = record.value();
            order.setStatus("PROCESSED");

            long processingMs = System.currentTimeMillis() - start;

            KafkaEvent event = new KafkaEvent();
            event.setType("CONSUMED");
            event.setPartition(record.partition());
            event.setOffset(record.offset());
            event.setConsumerGroup("order-processors");
            event.setConsumerId(shortThreadName());
            event.setProcessingMs(processingMs);
            event.setData(order);
            broadcast.broadcast(event);

            ack.acknowledge();

        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            ack.acknowledge();
        }
        // ProcessingException intentionally propagates to DefaultErrorHandler for retry + DLT
    }

    public void setSlowMode(boolean enabled) {
        this.slowMode = enabled;
        log.info("Slow consumer mode: {}", enabled);
    }

    public void setFailureRate(double rate) {
        this.failureRate = Math.max(0.0, Math.min(1.0, rate));
        log.info("Failure rate set to: {}", this.failureRate);
    }

    public void setConsumerCount(int count) {
        int clamped = Math.max(1, Math.min(3, count));
        MessageListenerContainer container = registry.getListenerContainer(CONTAINER_ID);
        if (container instanceof ConcurrentMessageListenerContainer<?, ?> concurrent) {
            container.stop();
            concurrent.setConcurrency(clamped);
            container.start();
            log.info("Consumer count set to: {}", clamped);

            KafkaEvent rebalanceEvent = new KafkaEvent();
            rebalanceEvent.setType("REBALANCE");
            rebalanceEvent.setGroupState("REBALANCING");
            rebalanceEvent.setRebalanceReason("consumer count changed to " + clamped);
            broadcast.broadcast(rebalanceEvent);
        }
    }

    private String shortThreadName() {
        String name = Thread.currentThread().getName();
        // Extract the concurrency index from the thread name (e.g. "...C-1" → "consumer-1")
        int dash = name.lastIndexOf('-');
        return dash >= 0 ? "consumer-" + name.substring(dash + 1) : "consumer-0";
    }

    public static class ProcessingException extends RuntimeException {
        public ProcessingException(String message) {
            super(message);
        }
    }
}
