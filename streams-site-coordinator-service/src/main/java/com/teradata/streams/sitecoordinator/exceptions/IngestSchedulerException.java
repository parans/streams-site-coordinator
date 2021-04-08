package com.teradata.streams.sitecoordinator.exceptions;

public class IngestSchedulerException extends Exception {
    public IngestSchedulerException(String message) {
        super(message);
    }

    public IngestSchedulerException(String message, Throwable cause) {
        super(message, cause);
    }
}
