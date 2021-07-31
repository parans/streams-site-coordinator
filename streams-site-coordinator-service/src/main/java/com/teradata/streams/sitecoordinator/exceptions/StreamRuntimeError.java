package com.teradata.streams.sitecoordinator.exceptions;

public enum StreamRuntimeError {
    NO_ERROR,
    CONNECTION_ERROR,
    RETRYABLE_INGEST_ERROR,
    INGEST_ERROR,
    CONSUME_ERROR,
    UNCHECKED_ERROR,
    OFFSET_COMMIT_ERROR
}
