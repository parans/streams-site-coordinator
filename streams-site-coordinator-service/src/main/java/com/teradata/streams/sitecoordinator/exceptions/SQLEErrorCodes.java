package com.teradata.streams.sitecoordinator.exceptions;

/**
 * Enum listing various error codes
 */
public enum SQLEErrorCodes {
    ERROR_CODE_9134(9134);

    private int value;
    SQLEErrorCodes(int errorCode) {
        this.value = errorCode;
    }

    public int getValue() {
        return value;
    }
}
