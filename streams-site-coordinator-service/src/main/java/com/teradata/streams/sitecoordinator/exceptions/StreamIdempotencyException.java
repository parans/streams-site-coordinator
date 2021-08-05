package com.teradata.streams.sitecoordinator.exceptions;

public class StreamIdempotencyException extends Exception {

    public StreamIdempotencyException(String message) {
        super(message);
    }

    public StreamIdempotencyException(String message, Throwable cause) {
        super(message, cause);
    }
}
