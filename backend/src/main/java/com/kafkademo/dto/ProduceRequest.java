package com.kafkademo.dto;

import java.math.BigDecimal;

public class ProduceRequest {

    private String customerId;
    private String product;
    private BigDecimal amount;
    private int count = 1;

    public String getCustomerId() { return customerId; }
    public void setCustomerId(String customerId) { this.customerId = customerId; }

    public String getProduct() { return product; }
    public void setProduct(String product) { this.product = product; }

    public BigDecimal getAmount() { return amount; }
    public void setAmount(BigDecimal amount) { this.amount = amount; }

    public int getCount() { return count; }
    public void setCount(int count) { this.count = count; }
}
