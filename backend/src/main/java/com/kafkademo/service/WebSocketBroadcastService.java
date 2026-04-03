package com.kafkademo.service;

import com.kafkademo.dto.KafkaEvent;
import org.springframework.messaging.simp.SimpMessagingTemplate;
import org.springframework.stereotype.Service;

@Service
public class WebSocketBroadcastService {

    private static final String TOPIC = "/topic/kafka-events";

    private final SimpMessagingTemplate messagingTemplate;

    public WebSocketBroadcastService(SimpMessagingTemplate messagingTemplate) {
        this.messagingTemplate = messagingTemplate;
    }

    public void broadcast(KafkaEvent event) {
        messagingTemplate.convertAndSend(TOPIC, event);
    }
}
