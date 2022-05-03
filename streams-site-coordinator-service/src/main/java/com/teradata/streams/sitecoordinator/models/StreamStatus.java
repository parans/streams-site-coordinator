package com.teradata.streams.sitecoordinator.models;

import com.teradata.streams.sitecoordinator.dto.worker.IngestTransferTaskStatusDTO;
import com.teradata.streams.sitecoordinator.ancillary.StreamRecordsIngestStats;
import com.teradata.streams.sitecoordinator.exceptions.StreamRuntimeError;
import com.teradata.streams.sitecoordinator.services.impl.QGDataExportManagerImpl;
import org.apache.commons.lang3.tuple.MutablePair;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.EnumMap;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.Callable;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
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
        STOPPING(com.teradata.streams.api.common.external.streams.StreamStatus.STOPPING), // Stop stream request scheduled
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
        this.workerToStreamStats = new HashMap<>();
        this.workerToErrorStats = new HashMap<>();
        this.batchesIngested = new AtomicInteger(0);
    }

    Logger logger = LoggerFactory.getLogger(StreamStatus.class);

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
    private Callable<Boolean> errorAction;
    private AtomicInteger batchesIngested;
    
    // The Left part of the pair is the running stats for the stream, the Right part of the pair 
    // is for the current export occurring. 
    private final Map<String, MutablePair<StreamStatistics, StreamStatistics>> workerToStreamStats;
    
    // The Left part of the pair is the running stats for the stream, the Right part of the pair 
    // is for the current export occurring.
    private final Map<String, MutablePair<StreamStatistics, StreamStatistics>> workerToErrorStats;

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

    public void setErrorAction(Callable<Boolean> errorAction) {
        this.errorAction = errorAction;
    }

    public Callable<Boolean> getErrorAction() {
        return this.errorAction;
    }

    public AtomicReference<STATE> getCurrentState() {
        return currentState;
    }

    public AtomicInteger getIngestRetryFailureCount() {
        return ingestRetryFailureCount;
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
     * Store timestamps for the current transfer to help calculate latency. Should only be called if records were 
     * actually exported. 
     * @param workerId WorkerId
     * @param oldestTimestamp Timestamp of the oldest record exported by worker (in epoch milliseconds)
     * @param oldestReadTimestamp Timestamp of when the oldest record was read from the event streaming
     *                            system (in epoch milliseconds)
     * @param averageTimestamp Timestamp of average record exported by worker (in epoch milliseconds)
     * @param recordsExported Number of records exported by the worker
     * @param bytesExported Number of bytes exported by the worker
     * @param isErrorExport True if this is an export to the error table, false if it's for the target table
     */
    public void updateStats(String workerId, long oldestTimestamp, long oldestReadTimestamp, long averageTimestamp,
                            long recordsExported, long bytesExported, boolean isErrorExport) {
        if (recordsExported <= 0) {
            return;
        }
        StreamStatistics stats = new StreamStatistics(oldestTimestamp, oldestReadTimestamp,
                averageTimestamp, recordsExported, bytesExported);
        if (isErrorExport) {
            workerToErrorStats.putIfAbsent(workerId, new MutablePair<>(null, null));
            MutablePair<StreamStatistics, StreamStatistics> workerStats = workerToErrorStats.get(workerId);
            workerStats.setRight(stats);
        } else {
            // First time reporting for this worker
            workerToStreamStats.putIfAbsent(workerId, new MutablePair<>(null, null));
            // Store these new stats in the Pair
            MutablePair<StreamStatistics, StreamStatistics> workerStats = workerToStreamStats.get(workerId);
            workerStats.setRight(stats);
        }
    }

    /**
     * Store stats for the current transfer to help calculate latency/throughput. 
     * @param workerId WorkerId
     * @param ingestTransferTaskStatusDTO TransferTaskStatus for the worker
     * @param isErrorExport True if this is an export to the error table, false if it's for the target table
     */
    public void updateStats(String workerId, IngestTransferTaskStatusDTO ingestTransferTaskStatusDTO, 
                            boolean isErrorExport) {
        if (ingestTransferTaskStatusDTO.getTransferredCount() <= 0) {
            // Ignore update from workers when there are no records to import, the timestamps may be null
            return;
        }

        updateStats(workerId, ingestTransferTaskStatusDTO.getOldestTimestampMs(), 
                ingestTransferTaskStatusDTO.getOldestReadTimestampMs(), 
                ingestTransferTaskStatusDTO.getAverageTimestampMs(),
                ingestTransferTaskStatusDTO.getTransferredCount(),
                ingestTransferTaskStatusDTO.getTransferredBytes(),
                isErrorExport);
    }

    /**
     * Sets the finish time of the export. At this point, latency can be calculated. This should only be called
     * if records were ingested. 
     * @param recordsExportedTimestamp Timestamp of when the Insert Select query completed (in milliseconds)
     */
    public void setRecordsExportedTimestamp(long recordsExportedTimestamp, boolean isErrorExport) {
        if (isErrorExport) {
            workerToErrorStats.forEach((workerId, pair) -> updateStreamStats(recordsExportedTimestamp, pair));
        } else {
            workerToStreamStats.forEach((workerId, pair) -> updateStreamStats(recordsExportedTimestamp, pair));
        }
    }
    
    public void clearCurrentExportStats(boolean isErrorExport) {
        if (isErrorExport) {
            workerToErrorStats.forEach((workerId, pair) -> pair.setRight(null));
        } else {
            workerToStreamStats.forEach((workerId, pair) -> pair.setRight(null));
        }
    }

    /**
     * Updates stream's stats when an export finishes. This means updating the stats for the stream's history with the
     * stats from the current export. 
     * @param recordsExportedTimestamp Timestamp in milliseconds of when the Insert Select query completed
     * @param stats Pair with the left being the stream stats and the right being the stats for the current export
     */
    private void updateStreamStats(long recordsExportedTimestamp, MutablePair<StreamStatistics, StreamStatistics> stats) {
        // Current stats may be null for a worker if it didn't export any records during the Insert Select. This
        // sometimes happens with multiple workers consuming data from an almost empty topic/partition. 
        if (stats.getRight() != null) {
            // Update stats for current export, then update overall stream stats
            stats.getRight().setExportFinishedTimestamp(recordsExportedTimestamp);
            // The left side is null if this in the first export
            if (stats.getLeft() == null) {
                stats.setLeft(stats.getRight());
            } else {
                stats.setLeft(StreamStatistics.averageStats(stats.getLeft(), stats.getRight()));
            }
        }
    }

    /**
     * Returns the max latency of this stream in milliseconds
     * @return max latency in milliseconds
     */
    public long getMaxLatencyMs() {
        return workerToStreamStats.values().stream()
                .map(MutablePair::getLeft)
                .filter(Objects::nonNull)
                .mapToLong(StreamStatistics::getMaxLatencyMs)
                .max()
                .orElse(0);
    }

    /**
     * Returns the average internal latency of this stream in milliseconds (time from reading a record to 
     * inserting it into the DB)
     * @return average internal latency in milliseconds
     */
    public long getAverageInternalLatencyMs() {
        return getLatencyMs(true);
    }

    /**
     * Returns the average latency of this stream in milliseconds
     * @return average latency in milliseconds
     */
    public long getAverageLatencyMs() {
        return getLatencyMs(false);
    }
    
    private long getLatencyMs(boolean isInternalLatency) {
        // Need to sum all worker averages and divide by total records
        long totalRecords = 0;
        double latency = 0.0;
        for (MutablePair<StreamStatistics, StreamStatistics> pair : workerToStreamStats.values()) {
            StreamStatistics stats = pair.getLeft();
            if (stats == null) {
                continue;
            }
            totalRecords += stats.getRecordsExported();
            if (isInternalLatency) {
                latency += (stats.getRecordsExported()) * stats.getAvgInternalLatencyMs();
            } else {
                latency += (stats.getRecordsExported() * stats.getAverageLatencyMs());
            }
        }
        if (totalRecords == 0) {
            return 0L;
        }
        return Math.round(latency / totalRecords);
    }

    /**
     * Returns the throughput for this stream
     * @return throughput in records per second
     */
    public double getThroughput() {
        long totalRecords = 0;
        double throughput = 0.0;
        for (MutablePair<StreamStatistics, StreamStatistics> pair: workerToStreamStats.values()) {
            StreamStatistics stats = pair.getLeft();
            if (stats == null) {
                continue;
            }
            totalRecords += stats.getRecordsExported();
            throughput += (stats.getThroughput() * stats.getRecordsExported());
        }
        if (totalRecords == 0) {
            return 0L;
        }
        double res = throughput / totalRecords;
        return (double) Math.round(res * 100) / 100;
    }

    public void updateLastCommittedOffsets(String shardOrPartition, String offsetValue) {
        this.lastCommitedOffsets.put(shardOrPartition, offsetValue);
    }

    /**
     * Returns the total number of bytes exported across all workers for the current export (not the
     * entire stream's history). 
     * @return Number of bytes exported in most recent export
     */
    public long getBytesExported() {
        return getBytesExported(workerToStreamStats.values().stream());
    }

    /**
     * Returns the total number of bytes exported across all workers for the current 'error' export (not
     * the entire stream's history).
     * @return Number of bytes exported in most recent error export
     */
    public long getErrorBytesExported() {
        return getBytesExported(workerToErrorStats.values().stream());
    }
    
    private long getBytesExported(java.util.stream.Stream<MutablePair<StreamStatistics, StreamStatistics>> statsStream) {
        return statsStream
                .map(MutablePair::getRight)
                .filter(Objects::nonNull)
                .mapToLong(StreamStatistics::getBytesExported)
                .sum();
    }

    public int readyForIngestRecordsCount() {
       return readyForIngestRecordCount.get();
    }

    public int readyForIngestErrorRecordsCount() {
        return readyForIngestErrorRecordCount.get();
    }

    public boolean isDataRecordsAvailableToIngest() {
        return readyForIngestRecordCount.get() > 0;
    }

    public boolean isErrorRecordsAvailableToIngest() {
        return readyForIngestErrorRecordsCount() > 0;
    }

    public void updateReadyForIngestRecordsCount(int recordsCount) {
        this.readyForIngestRecordCount.set(recordsCount);
    }

    public void updateReadyForIngestErrorRecordsCount(int errorRecordsCount) {
        this.readyForIngestErrorRecordCount.set(errorRecordsCount);
    }

    public int getLastIngestedRecordBatches() {
        return this.batchesIngested.get();
    }

    public void setLastIngestRecordBatches(int batchesIngested) {
        this.batchesIngested.set(batchesIngested);
    }
}
