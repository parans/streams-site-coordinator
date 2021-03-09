package com.teradata.streams.sitecoordinator.exceptions;

public class InvalidWorkerStateException extends Exception {
    public InvalidWorkerStateException(String message) {
        super(message);
    }

    public InvalidWorkerStateException(String message, Throwable cause) {
        super(message, cause);
    }
}
