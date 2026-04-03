package com.kafkademo.service;

import com.kafkademo.dto.KafkaEvent;
import com.kafkademo.model.Order;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.stereotype.Service;

@Service
public class DltConsumerService {

    private static final Logger log = LoggerFactory.getLogger(DltConsumerService.class);

    private final WebSocketBroadcastService broadcast;

    public DltConsumerService(WebSocketBroadcastService broadcast) {
        this.broadcast = broadcast;
    }

    @KafkaListener(
        topics = "${kafka.topic.dlt}",
        groupId = "dlt-monitor"
    )
    public void consumeDlt(
            ConsumerRecord<String, Order> record,
            @Header(name = KafkaHeaders.DLT_ORIGINAL_PARTITION, required = false) Integer originalPartition,
            @Header(name = KafkaHeaders.DLT_ORIGINAL_OFFSET, required = false) Long originalOffset,
            @Header(name = KafkaHeaders.DLT_EXCEPTION_MESSAGE, required = false) String errorMessage,
            Acknowledgment ack) {

        log.warn("DLT message: partition={} offset={}", record.partition(), record.offset());

        KafkaEvent event = new KafkaEvent();
        event.setType("DLT");
        event.setPartition(record.partition());
        event.setOffset(record.offset());
        event.setOriginalPartition(originalPartition);
        event.setOriginalOffset(originalOffset);
        event.setError(errorMessage != null ? errorMessage : "Unknown error");
        event.setData(record.value());
        broadcast.broadcast(event);

        ack.acknowledge();
    }
}
