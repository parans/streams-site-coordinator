package com.teradata.streams.sitecoordinator.models;

import com.teradata.streams.sitecoordinator.exceptions.StreamRuntimeError;

import java.util.EnumMap;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

public class StreamStatus {

    
    /**
     * Stream lifecycle state changes
     * NEW -> CONFIGURED -> CREATED -> loop(ACTIVE -> DATA_TRANSFER_ACTIVE -> ACTIVE)  -> STOPPED -> DELETED
     */
    public enum STATE {
        //Mapping from internal stream status(used by site coordinator) to external stream status(used by management plane)
        NEW(com.teradata.streams.api.common.external.streams.StreamStatus.STARTING),// Stream object has not yet been validated
        CONFIGURED(com.teradata.streams.api.common.external.streams.StreamStatus.STARTING), // Validated not started
        CREATED(com.teradata.streams.api.common.external.streams.StreamStatus.STARTING), // Resources provisioned, tasks not scheduled
        ACTIVE(com.teradata.streams.api.common.external.streams.StreamStatus.STARTED),// Resources provisioned , tasks scheduled
        DATA_TRANSFER_ACTIVE(com.teradata.streams.api.common.external.streams.StreamStatus.STARTED),// Resources provisioned , tasks scheduled
        STOPPED(com.teradata.streams.api.common.external.streams.StreamStatus.STOPPED), // Resources provisioned, tasks not scheduled
        DELETED(com.teradata.streams.api.common.external.streams.StreamStatus.STOPPING),// Resources de provisioned
        ERROR(com.teradata.streams.api.common.external.streams.StreamStatus.ERROR), //When stream has errored out
        RESET(com.teradata.streams.api.common.external.streams.StreamStatus.STARTED); //Stream is being reset to previous offset
        
        private com.teradata.streams.api.common.external.streams.StreamStatus externalStatus;
        
        STATE(com.teradata.streams.api.common.external.streams.StreamStatus status) {
            this.externalStatus = status;
        }
        
        public com.teradata.streams.api.common.external.streams.StreamStatus externalStatus() {
            return externalStatus;
        }
    }

    public StreamStatus() {
        this.currentState = new AtomicReference<>(STATE.NEW);
        this.readyForIngestRecordCount = new AtomicInteger(0);
        this.readyForIngestErrorRecordCount = new AtomicInteger(0);
        this.ingestRetryFailureCount = new AtomicInteger(0);
        this.errorCounts = new EnumMap<>(StreamRuntimeError.class);
        this.currentIngestedOffsets = new HashMap<>();
        this.lastCommitedOffsets = new HashMap<>();
    }
    private AtomicReference<STATE> currentState;
    // Timestamps
    private long lastUpdated;
    private long lastIngestUpdateTime;
    private long lastConsumeUpdateTime;
    // Ingest status
    private AtomicInteger ingestRetryFailureCount;
    private AtomicInteger readyForIngestRecordCount;
    private AtomicInteger readyForIngestErrorRecordCount;
    private String reason;
    private Map<StreamRuntimeError,StreamErrorCount> errorCounts;
    private Map<String, String> currentIngestedOffsets;
    private Map<String, String> lastCommitedOffsets;

    public Map<String, String> getCurrentIngestedOffsets() {
        return currentIngestedOffsets;
    }

    public Map<String, String> getLastCommitedOffsets() {
        return lastCommitedOffsets;
    }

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
    
    public AtomicInteger getReadyForIngestErrorRecordCount() {
        return readyForIngestErrorRecordCount;
    }

    public void clearRuntimeError(StreamRuntimeError streamRuntimeError){
        this.errorCounts.remove(streamRuntimeError);
    }
    public void incrementErrorCount(StreamRuntimeError streamRuntimeError){
        StreamErrorCount errorCount = this.errorCounts.computeIfAbsent(streamRuntimeError,k-> new StreamErrorCount());
        errorCount.increaseCount(1);
    }

    public Map<StreamRuntimeError, StreamErrorCount> getErrorCounts() {
        return errorCounts;
    }

    public void updateOffset(String shardOrPartition, String offsetValue){
        this.currentIngestedOffsets.put(shardOrPartition,offsetValue);
    }

    /**
     * Store timestamps for the current transfer to help calculate latency. 
     * @param workerId WorkerId
     * @param oldestTimestamp Timestamp of oldest record exported by worker
     * @param averageTimestamp Timestamp of average record exported by worker
     * @param recordsExported Number of records exported by the worker
     */
    public void updateLatencyStats(String workerId, long oldestTimestamp, long averageTimestamp,
                                   long recordsExported) {
        // TODO - STREAMING-1353 (report latency/throughput)
    }

    /**
     * Sets the finish time of the export. At this point, latency can be calculated. 
     * @param recordsExportedTimestamp Timestamp of when the Insert Select query completed
     */
    public void setRecordsExportedTimestamp(long recordsExportedTimestamp) {
        // TODO - STREAMING-1353 (report latency/throughput)
    }

    /**
     * Returns the max latency of this stream in milliseconds
     * @return max latency in milliseconds
     */
    public long getMaxLatencyMs() {
        // TODO - STREAMING-1353 (report latency/throughput)
        return 0L;
    }

    /**
     * Returns the average latency of this stream in milliseconds
     * @return average latency in milliseconds
     */
    public long getAverageLatencyMs() {
        // TODO - STREAMING-1353 (report latency/throughput)
        return 0L;
    }

    public void updateLastCommittedOffsets(String shardOrPartition, String offsetValue) {
        this.lastCommitedOffsets.put(shardOrPartition, offsetValue);
    }
}
