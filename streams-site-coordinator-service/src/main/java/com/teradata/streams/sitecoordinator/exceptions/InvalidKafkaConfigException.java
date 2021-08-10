package com.teradata.streams.sitecoordinator.exceptions;

public class InvalidKafkaConfigException extends RuntimeException {
    public InvalidKafkaConfigException(String message) {
        super(message);
    }
}

