package com.teradata.streams.sitecoordinator.exceptions;

public class InvalidKinesisConfigException extends RuntimeException{
    public InvalidKinesisConfigException(String message) {
        super(message);
    }
}
