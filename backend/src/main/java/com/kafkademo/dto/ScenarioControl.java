package com.kafkademo.dto;

public class ScenarioControl {

    private Boolean slowMode;
    private Double failureRate;     // 0.0 – 1.0
    private Integer consumerCount;  // 1 – 3
    private Boolean idempotentMode;

    public Boolean getSlowMode() { return slowMode; }
    public void setSlowMode(Boolean slowMode) { this.slowMode = slowMode; }

    public Double getFailureRate() { return failureRate; }
    public void setFailureRate(Double failureRate) { this.failureRate = failureRate; }

    public Integer getConsumerCount() { return consumerCount; }
    public void setConsumerCount(Integer consumerCount) { this.consumerCount = consumerCount; }

    public Boolean getIdempotentMode() { return idempotentMode; }
    public void setIdempotentMode(Boolean idempotentMode) { this.idempotentMode = idempotentMode; }
}
