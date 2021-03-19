package com.teradata.streams.sitecoordinator.exceptions;

import javax.validation.constraints.NotNull;

public class InvalidRequestException extends RuntimeException {
    public InvalidRequestException(@NotNull String message, Throwable error) {
        super(message, error);
    }
}
