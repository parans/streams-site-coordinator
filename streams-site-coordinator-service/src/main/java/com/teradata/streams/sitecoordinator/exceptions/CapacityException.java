package com.teradata.streams.sitecoordinator.exceptions;

public class CapacityException extends  Exception{
    public CapacityException(String message) {
        super(message);
    }

    public CapacityException(String message, Throwable cause) {
        super(message, cause);
    }
}
