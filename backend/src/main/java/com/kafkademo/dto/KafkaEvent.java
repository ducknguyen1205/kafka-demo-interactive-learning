package com.kafkademo.dto;

import com.fasterxml.jackson.annotation.JsonInclude;

import java.util.Map;

@JsonInclude(JsonInclude.Include.NON_NULL)
public class KafkaEvent {

    private String type;            // PRODUCED, CONSUMED, FAILED, DLT, METRICS, REBALANCE
    private Integer partition;
    private Long offset;
    private String key;
    private String consumerGroup;
    private String consumerId;
    private Long processingMs;
    private Integer attempt;
    private String error;
    private Long nextRetryMs;
    private Integer originalPartition;
    private Long originalOffset;
    private Map<Integer, Long> lag;                  // partition -> lag count
    private Map<String, int[]> assignments;          // consumerId -> partition array
    private String groupState;
    private String rebalanceReason;
    private Object data;

    public String getType() { return type; }
    public void setType(String type) { this.type = type; }

    public Integer getPartition() { return partition; }
    public void setPartition(Integer partition) { this.partition = partition; }

    public Long getOffset() { return offset; }
    public void setOffset(Long offset) { this.offset = offset; }

    public String getKey() { return key; }
    public void setKey(String key) { this.key = key; }

    public String getConsumerGroup() { return consumerGroup; }
    public void setConsumerGroup(String consumerGroup) { this.consumerGroup = consumerGroup; }

    public String getConsumerId() { return consumerId; }
    public void setConsumerId(String consumerId) { this.consumerId = consumerId; }

    public Long getProcessingMs() { return processingMs; }
    public void setProcessingMs(Long processingMs) { this.processingMs = processingMs; }

    public Integer getAttempt() { return attempt; }
    public void setAttempt(Integer attempt) { this.attempt = attempt; }

    public String getError() { return error; }
    public void setError(String error) { this.error = error; }

    public Long getNextRetryMs() { return nextRetryMs; }
    public void setNextRetryMs(Long nextRetryMs) { this.nextRetryMs = nextRetryMs; }

    public Integer getOriginalPartition() { return originalPartition; }
    public void setOriginalPartition(Integer originalPartition) { this.originalPartition = originalPartition; }

    public Long getOriginalOffset() { return originalOffset; }
    public void setOriginalOffset(Long originalOffset) { this.originalOffset = originalOffset; }

    public Map<Integer, Long> getLag() { return lag; }
    public void setLag(Map<Integer, Long> lag) { this.lag = lag; }

    public Map<String, int[]> getAssignments() { return assignments; }
    public void setAssignments(Map<String, int[]> assignments) { this.assignments = assignments; }

    public String getGroupState() { return groupState; }
    public void setGroupState(String groupState) { this.groupState = groupState; }

    public String getRebalanceReason() { return rebalanceReason; }
    public void setRebalanceReason(String rebalanceReason) { this.rebalanceReason = rebalanceReason; }

    public Object getData() { return data; }
    public void setData(Object data) { this.data = data; }
}
