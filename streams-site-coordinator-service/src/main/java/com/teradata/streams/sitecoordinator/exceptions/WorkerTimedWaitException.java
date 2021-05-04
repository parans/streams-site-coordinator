package com.teradata.streams.sitecoordinator.exceptions;

public class WorkerTimedWaitException extends Exception {

    public WorkerTimedWaitException(String message, Throwable cause) {
        super(message, cause);
    }

    public WorkerTimedWaitException(String message) {
        super(message);
    }
}
