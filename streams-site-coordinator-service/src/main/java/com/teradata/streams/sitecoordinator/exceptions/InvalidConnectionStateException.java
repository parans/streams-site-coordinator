package com.teradata.streams.sitecoordinator.exceptions;

public class InvalidConnectionStateException extends Exception {

    public InvalidConnectionStateException(String message, Throwable cause) {
        super(message, cause);
    }

    public InvalidConnectionStateException(String message) {
        super(message);
    }
}
