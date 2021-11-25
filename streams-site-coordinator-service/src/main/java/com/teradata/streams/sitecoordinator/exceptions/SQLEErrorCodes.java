package com.teradata.streams.sitecoordinator.exceptions;

/**
 * Enum listing various error codes
 */
public enum SQLEErrorCodes {
    ERROR_CODE_9134(9134),
    ERROR_CODE_2644(2644);

    private int value;
    SQLEErrorCodes(int errorCode) {
        this.value = errorCode;
    }

    public int getValue() {
        return value;
    }
}
