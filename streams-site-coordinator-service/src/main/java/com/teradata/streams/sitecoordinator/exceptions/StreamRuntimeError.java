package com.teradata.streams.sitecoordinator.exceptions;

//Change the name to RuntimeStatus
public enum StreamRuntimeError {
    NO_ERROR,
    CONNECTION_ERROR,
    RETRYABLE_INGEST_ERROR,
    INGEST_DISK_FULL_ERROR,
    INGEST_ERROR,
    CONSUME_ERROR,
    OFFSET_COMMIT_ERROR,
    UNCHECKED_ERROR;
}
