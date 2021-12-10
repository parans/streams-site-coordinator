package com.teradata.streams.sitecoordinator.models;

import com.teradata.streams.sitecoordinator.exceptions.StreamRuntimeError;

/**
 * Status of an ingest query is reported using this class
 */
public class IngestQueryStatus {
    private int ingestCount;
    private StreamRuntimeError runtimeError;
    private String errorMessage;

    public int getIngestCount() {
        return ingestCount;
    }

    public StreamRuntimeError getRuntimeError() {
        return runtimeError;
    }

    public String getErrorMessage() {
        return errorMessage;
    }

    public IngestQueryStatus(int ingestCount, StreamRuntimeError runtimeError, String errorMessage) {
        this.ingestCount = ingestCount;
        this.runtimeError = runtimeError;
        this.errorMessage = errorMessage;
    }
}
