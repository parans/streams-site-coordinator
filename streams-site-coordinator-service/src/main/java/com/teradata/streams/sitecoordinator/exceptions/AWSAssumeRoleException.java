package com.teradata.streams.sitecoordinator.exceptions;

public class AWSAssumeRoleException extends RuntimeException {
    public AWSAssumeRoleException(String message) {
        super(message);
    }
}
