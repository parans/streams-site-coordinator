package com.teradata.streams.sitecoordinator.exceptions;

public class WorkerOrchestratorException extends Exception {

    public WorkerOrchestratorException(String message) {
        super(message);
    }

    public WorkerOrchestratorException(String message, Throwable cause) {
        super(message, cause);
    }
}
