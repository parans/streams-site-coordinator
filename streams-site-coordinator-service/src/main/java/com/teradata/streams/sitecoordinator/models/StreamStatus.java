package com.teradata.streams.sitecoordinator.models;

import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

public class StreamStatus {

    /**
     * Stream lifecycle state changes
     * NEW -> CONFIGURED -> CREATED -> loop(ACTIVE -> DATA_TRANSFER_ACTIVE -> ACTIVE)  -> STOPPED -> DELETED
     */
    public enum STATE {
        NEW,// Stream object has not yet been validated
        CONFIGURED, // Validated not started
        CREATED, // Resources provisioned, tasks not scheduled
        ACTIVE,// Resources provisioned , tasks scheduled
        DATA_TRANSFER_ACTIVE,// Resources provisioned , tasks scheduled
        STOPPED, // Resources provisioned, tasks not scheduled
        DELETED,// Resources de provisioned
        ERROR //When stream has errored out
        }

    public StreamStatus() {
        this.currentState = new AtomicReference<>(STATE.NEW);
        this.readyForIngestRecordCount = new AtomicInteger(0);
        this.ingestRetryFailureCount = new AtomicInteger(0);
    }
    private AtomicReference<STATE> currentState;
    // Timestamps
    private long lastUpdated;
    private long lastIngestUpdateTime;
    private long lastConsumeUpdateTime;
    // Ingest status
    private AtomicInteger ingestRetryFailureCount;
    private AtomicInteger readyForIngestRecordCount;
    private String reason;

    public long getLastUpdated() {
        return lastUpdated;
    }

    public void setLastUpdated(long lastUpdated) {
        this.lastUpdated = lastUpdated;
    }

    public long getLastIngestUpdateTime() {
        return lastIngestUpdateTime;
    }

    public void setLastIngestUpdateTime(long lastIngestUpdateTime) {
        this.lastIngestUpdateTime = lastIngestUpdateTime;
    }

    public long getLastConsumeUpdateTime() {
        return lastConsumeUpdateTime;
    }

    public void setLastConsumeUpdateTime(long lastConsumeUpdateTime) {
        this.lastConsumeUpdateTime = lastConsumeUpdateTime;
    }

    public String getReason() {
        return reason;
    }

    public void setReason(String reason) {
        this.reason = reason;
    }

    public AtomicReference<STATE> getCurrentState() {
        return currentState;
    }

    public AtomicInteger getIngestRetryFailureCount() {
        return ingestRetryFailureCount;
    }

    public AtomicInteger getReadyForIngestRecordCount() {
        return readyForIngestRecordCount;
    }
}