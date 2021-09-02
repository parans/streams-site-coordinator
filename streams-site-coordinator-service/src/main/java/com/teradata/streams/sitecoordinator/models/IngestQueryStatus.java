package com.teradata.streams.sitecoordinator.models;

import com.teradata.streams.sitecoordinator.exceptions.StreamRuntimeError;

/**
 * Status of an ingest query is reported using this class
 */
public class IngestQueryStatus {
    private int ingestCount;
    private StreamRuntimeError runtimeError;

    public int getIngestCount() {
        return ingestCount;
    }

    public StreamRuntimeError getRuntimeError() {
        return runtimeError;
    }

    public IngestQueryStatus(int ingestCount, StreamRuntimeError runtimeError) {
        this.ingestCount = ingestCount;
        this.runtimeError = runtimeError;
    }
}
