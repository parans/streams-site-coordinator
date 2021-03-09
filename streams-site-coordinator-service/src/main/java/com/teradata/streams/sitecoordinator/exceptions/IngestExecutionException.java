package com.teradata.streams.sitecoordinator.exceptions;

public class IngestExecutionException extends Exception {
    public IngestExecutionException(String message) {
        super(message);
    }

    public IngestExecutionException(String message, Throwable cause) {
        super(message, cause);
    }
}
