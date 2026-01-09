package com.stream.base.domain;

import lombok.Data;

@Data
public class OrderDLQWrapper {
    private Order originalOrder;
    private String errorMessage;
    private String errorClass;
    private String stackTrace;
    private long timestamp;
    private int retryCount;
    private String service;
    private String originalTopic;
}
