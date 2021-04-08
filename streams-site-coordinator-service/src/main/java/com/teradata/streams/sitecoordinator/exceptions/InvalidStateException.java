package com.teradata.streams.sitecoordinator.exceptions;

public class InvalidStateException extends RuntimeException {

    public InvalidStateException(String message, Throwable cause) {
        super(message, cause);
    }

    public InvalidStateException(String message) {
        super(message);
    }

}
