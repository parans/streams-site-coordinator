package com.teradata.streams.sitecoordinator.constants;

public enum TDSqleDataSourceErrors {
    HOST_UNREACHABLE("[Error 1000]"),
    LOGIN_TIMEOUT("[Error 1277]"),
    INVALID_LOGIN_CREDENTIALS("[Error 8017]");

    private final String errorCode;

    TDSqleDataSourceErrors(String errorCode) {
        this.errorCode = errorCode;
    }

    public String errorCode() {
        return errorCode;
    }
}
