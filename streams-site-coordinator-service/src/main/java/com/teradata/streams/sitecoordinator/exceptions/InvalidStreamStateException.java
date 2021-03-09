package com.teradata.streams.sitecoordinator.exceptions;

public class InvalidStreamStateException extends Exception {
    public InvalidStreamStateException(String message) {
        super(message);
    }

    public InvalidStreamStateException(String message, Throwable cause) {
        super(message, cause);
    }
}
