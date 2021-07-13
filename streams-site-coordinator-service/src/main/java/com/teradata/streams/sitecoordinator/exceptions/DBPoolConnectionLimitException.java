package com.teradata.streams.sitecoordinator.exceptions;

public class DBPoolConnectionLimitException extends Exception {
    public DBPoolConnectionLimitException(String message) {
        super(message);
    }

    public DBPoolConnectionLimitException(String message, Throwable cause) {
        super(message, cause);
    }
}
