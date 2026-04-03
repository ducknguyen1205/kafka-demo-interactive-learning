package com.kafkademo.service;

import com.kafkademo.dto.KafkaEvent;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.ConsumerGroupDescription;
import org.apache.kafka.clients.admin.ListOffsetsResult;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaAdmin;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;

import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.ConcurrentHashMap;

@Service
public class KafkaMetricsService {

    private static final Logger log = LoggerFactory.getLogger(KafkaMetricsService.class);
    private static final String GROUP_ID = "order-processors";

    private final KafkaAdmin kafkaAdmin;
    private final WebSocketBroadcastService broadcast;

    @Value("${kafka.topic.orders}")
    private String ordersTopic;

    @Value("${kafka.topic.partitions}")
    private int partitionCount;

    // Stable mapping from full consumer ID to short display name
    private final Map<String, String> consumerIdMap = new ConcurrentHashMap<>();
    private final AtomicInteger consumerCounter = new AtomicInteger(0);

    public KafkaMetricsService(KafkaAdmin kafkaAdmin, WebSocketBroadcastService broadcast) {
        this.kafkaAdmin = kafkaAdmin;
        this.broadcast = broadcast;
    }

    @Scheduled(fixedDelay = 2000)
    public void pollAndBroadcast() {
        try (AdminClient client = AdminClient.create(kafkaAdmin.getConfigurationProperties())) {
            Map<Integer, Long> lag = computeLag(client);
            Map<String, int[]> assignments = computeAssignments(client);
            String groupState = getGroupState(client);

            KafkaEvent event = new KafkaEvent();
            event.setType("METRICS");
            event.setLag(lag);
            event.setAssignments(assignments);
            event.setGroupState(groupState);
            broadcast.broadcast(event);

        } catch (Exception e) {
            log.debug("Metrics poll skipped (Kafka may be starting): {}", e.getMessage());
        }
    }

    private Map<Integer, Long> computeLag(AdminClient client)
            throws ExecutionException, InterruptedException {

        List<TopicPartition> partitions = buildPartitionList();

        // Get consumer group committed offsets
        Map<TopicPartition, OffsetAndMetadata> committed =
                client.listConsumerGroupOffsets(GROUP_ID)
                      .partitionsToOffsetAndMetadata()
                      .get();

        // Get end (latest) offsets via AdminClient
        Map<TopicPartition, OffsetSpec> request = new HashMap<>();
        partitions.forEach(tp -> request.put(tp, OffsetSpec.latest()));

        Map<TopicPartition, ListOffsetsResult.ListOffsetsResultInfo> endOffsets =
                client.listOffsets(request).all().get();

        Map<Integer, Long> lag = new HashMap<>();
        for (TopicPartition tp : partitions) {
            ListOffsetsResult.ListOffsetsResultInfo info = endOffsets.get(tp);
            long endOffset = info != null ? info.offset() : 0;
            OffsetAndMetadata meta = committed.get(tp);
            long committedOffset = meta != null ? meta.offset() : 0;
            lag.put(tp.partition(), Math.max(0, endOffset - committedOffset));
        }
        return lag;
    }

    private Map<String, int[]> computeAssignments(AdminClient client)
            throws ExecutionException, InterruptedException {

        Map<String, ConsumerGroupDescription> groups =
                client.describeConsumerGroups(List.of(GROUP_ID)).all().get();

        ConsumerGroupDescription desc = groups.get(GROUP_ID);
        if (desc == null) return Map.of();

        Map<String, int[]> assignments = new HashMap<>();
        desc.members().forEach(member -> {
            int[] partitions = member.assignment().topicPartitions().stream()
                    .filter(tp -> tp.topic().equals(ordersTopic))
                    .mapToInt(TopicPartition::partition)
                    .sorted()
                    .toArray();

            String displayId = consumerIdMap.computeIfAbsent(
                    member.consumerId(),
                    id -> "consumer-" + (consumerCounter.incrementAndGet())
            );
            assignments.put(displayId, partitions);
        });
        return assignments;
    }

    private String getGroupState(AdminClient client)
            throws ExecutionException, InterruptedException {

        Map<String, ConsumerGroupDescription> groups =
                client.describeConsumerGroups(List.of(GROUP_ID)).all().get();
        ConsumerGroupDescription desc = groups.get(GROUP_ID);
        return desc != null ? desc.state().toString() : "UNKNOWN";
    }

    private List<TopicPartition> buildPartitionList() {
        TopicPartition[] tps = new TopicPartition[partitionCount];
        for (int i = 0; i < partitionCount; i++) {
            tps[i] = new TopicPartition(ordersTopic, i);
        }
        return Arrays.asList(tps);
    }
}
