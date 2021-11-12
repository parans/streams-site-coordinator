package com.teradata.streams.sitecoordinator.models;

import java.time.Duration;
import java.time.Instant;

/**
 * Holds fields necessary for calculating latency/throughput for a Stream. This includes the 
 * number of records, timestamps of when records were put in the Event Streaming Service, time 
 * when the export completed, etc. 
 */
public class StreamStatistics {
    
    private Instant oldestTimestamp;
    private Instant averageTimestamp;
    private long recordsExported;
    private long bytesExported;
    // When the export finished, needed to calculate latency/throughput
    private Instant exportFinishedTimestamp;
    // The following will be calculated after the export completes
    private long maxLatencyMs;
    private long averageLatencyMs;
    private long throughput;
    
    public StreamStatistics(long oldestTimestamp, long averageTimestamp, long recordsExported, long bytesExported) {
        this.oldestTimestamp = Instant.ofEpochMilli(oldestTimestamp);
        this.averageTimestamp = Instant.ofEpochMilli(averageTimestamp);
        this.recordsExported = recordsExported;
        this.bytesExported = bytesExported;
    }
    
    private StreamStatistics() {
    }

    public long getRecordsExported() {
        return recordsExported;
    }

    public void setRecordsExported(long recordsExported) {
        this.recordsExported = recordsExported;
    }
    
    public long getBytesExported() {
        return bytesExported;
    }
    
    public void setBytesExported(long bytesExported) {
        this.bytesExported = bytesExported;
    }
    

    /**
     * Sets the time of when the export finished. This also calculates the latency and throughput stats
     * @param exportFinishedTimestamp Timestamp in milliseconds
     */
    public void setExportFinishedTimestamp(long exportFinishedTimestamp) {
        this.exportFinishedTimestamp = Instant.ofEpochMilli(exportFinishedTimestamp);
        calculateStats();
    }

    public long getMaxLatencyMs() {
        return maxLatencyMs;
    }

    public void setMaxLatencyMs(long maxLatencyMs) {
        this.maxLatencyMs = maxLatencyMs;
    }

    public long getAverageLatencyMs() {
        return averageLatencyMs;
    }

    public void setAverageLatencyMs(long averageLatencyMs) {
        this.averageLatencyMs = averageLatencyMs;
    }

    public long getThroughput() {
        return throughput;
    }

    public void setThroughput(long throughput) {
        this.throughput = throughput;
    }
    
    private void calculateStats() {
        maxLatencyMs = Duration.between(oldestTimestamp, exportFinishedTimestamp).toMillis();
        Duration averageDuration = Duration.between(averageTimestamp, exportFinishedTimestamp);
        averageLatencyMs = averageDuration.toMillis();
        throughput = Math.round(recordsExported / (averageDuration.toMillis() / 1000.0));
    }

    /**
     * Creates a new StreamStatistics based on two others by averaging them. This can be used to update statistics using
     * ones describing a current ongoing export and one describing previous exports. 
     * @param first One StreamStatistics
     * @param second Another StreamStatistics
     * @return A new StreamStatistics that contains latency and throughput stats based on the two given ones
     */
    public static StreamStatistics averageStats(StreamStatistics first, StreamStatistics second) {
        StreamStatistics newStats = new StreamStatistics();
        newStats.setMaxLatencyMs(Math.max(first.getMaxLatencyMs(), second.getMaxLatencyMs()));
        
        double firstAverageLatency = first.getAverageLatencyMs() * (first.getRecordsExported() * 1.0);
        double secondAverageLatency = second.getAverageLatencyMs() * (second.getRecordsExported() * 1.0);
        long totalRecordsExported = first.getRecordsExported() + second.getRecordsExported();
        long averageLatency = Math.round((firstAverageLatency + secondAverageLatency) / totalRecordsExported);
        newStats.setAverageLatencyMs(averageLatency);
        
        double firstThroughput = first.getThroughput() * first.getRecordsExported() * 1.0;
        double secondThroughput = second.getThroughput() * second.getRecordsExported() * 1.0;
        long newThroughput = Math.round((firstThroughput + secondThroughput) / totalRecordsExported);
        newStats.setThroughput(newThroughput);
        
        newStats.setRecordsExported(totalRecordsExported);
        newStats.setBytesExported(first.getBytesExported() + second.getBytesExported());
        return newStats;
    }
    
}
