package com.teradata.streams.sitecoordinator.exceptions;

public class CoordinatorManagerException extends Exception {

    public CoordinatorManagerException(String message, Throwable cause) {
        super(message, cause);
    }

    public CoordinatorManagerException(String message) {
        super(message);
    }
}
