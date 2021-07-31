package com.teradata.streams.sitecoordinator.exceptions;

public class IngestExecutionException extends  Exception{

    private int sqlErrorCode;

    public IngestExecutionException(String message) {
        super(message);
    }

    public IngestExecutionException(String message, int sqlErrorCode, Throwable cause) {
        super(message, cause);
        this.sqlErrorCode = sqlErrorCode;
    }

    public int getSqlErrorCode() {
        return sqlErrorCode;
    }
}
