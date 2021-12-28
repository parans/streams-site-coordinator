package com.teradata.streams.sitecoordinator.exceptions;

public class SecretNotFoundException extends RuntimeException{
    public SecretNotFoundException(String message) {
        super(message);
    }
}
