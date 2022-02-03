package com.teradata.streams.sitecoordinator.models;

import java.time.Duration;
import java.time.Instant;

/**
 * Holds fields necessary for calculating latency/throughput for a Stream. This includes the 
 * number of records, timestamps of when records were put in the Event Streaming Service, time 
 * when the export completed, etc. 
 */
public class StreamStatistics {
    
    // Oldest timestamp from the event streaming service (when the record was written)
    private Instant oldestTimestamp;
    // Oldest timestamp from when the record was read from the event streaming service
    private Instant oldestReadTimestamp;
    // Average timestamp of the records from the event streaming service (when the records were written)
    private Instant averageTimestamp;
    private long recordsExported;
    private long bytesExported;
    // When the export finished, needed to calculate latency/throughput
    private Instant exportFinishedTimestamp;
    // The following will be calculated after the export completes
    private long maxLatencyMs;
    private long avgInternalLatencyMs;
    private long averageLatencyMs;
    private double throughput;
    
    public StreamStatistics(long oldestTimestamp, long oldestReadTimestamp, 
                            long averageTimestamp, long recordsExported, long bytesExported) {
        this.oldestTimestamp = Instant.ofEpochMilli(oldestTimestamp);
        this.oldestReadTimestamp = Instant.ofEpochMilli(oldestReadTimestamp);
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
    
    public long getAvgInternalLatencyMs() {
        return avgInternalLatencyMs;
    }
    
    public void setAvgInternalLatencyMs(long avgInternalLatencyMs) {
        this.avgInternalLatencyMs = avgInternalLatencyMs;
    }

    public long getAverageLatencyMs() {
        return averageLatencyMs;
    }

    public void setAverageLatencyMs(long averageLatencyMs) {
        this.averageLatencyMs = averageLatencyMs;
    }

    public double getThroughput() {
        return throughput;
    }

    public void setThroughput(double throughput) {
        this.throughput = throughput;
    }
    
    private void calculateStats() {
        maxLatencyMs = Duration.between(oldestTimestamp, exportFinishedTimestamp).toMillis();
        Duration averageDuration = Duration.between(averageTimestamp, exportFinishedTimestamp);
        averageLatencyMs = averageDuration.toMillis();
        avgInternalLatencyMs = Duration.between(oldestReadTimestamp, exportFinishedTimestamp).toMillis();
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
        
        // Calculate overall average latency
        double firstAverageLatency = first.getAverageLatencyMs() * (first.getRecordsExported() * 1.0);
        double secondAverageLatency = second.getAverageLatencyMs() * (second.getRecordsExported() * 1.0);
        long totalRecordsExported = first.getRecordsExported() + second.getRecordsExported();
        long averageLatency = Math.round((firstAverageLatency + secondAverageLatency) / totalRecordsExported);
        newStats.setAverageLatencyMs(averageLatency);
        
        // Calculate internal average latency
        double firstInternalLatency = first.getAvgInternalLatencyMs() * (first.getRecordsExported() * 1.0);
        double secondInternalLatency = second.getAvgInternalLatencyMs() * (second.getRecordsExported() * 1.0);
        long internalLatency = Math.round((firstInternalLatency + secondInternalLatency) / totalRecordsExported);
        newStats.setAvgInternalLatencyMs(internalLatency);
        
        double firstThroughput = first.getThroughput() * first.getRecordsExported() * 1.0;
        double secondThroughput = second.getThroughput() * second.getRecordsExported() * 1.0;
        double newThroughput = (firstThroughput + secondThroughput) / totalRecordsExported;
        newStats.setThroughput(newThroughput);
        
        newStats.setRecordsExported(totalRecordsExported);
        newStats.setBytesExported(first.getBytesExported() + second.getBytesExported());
        return newStats;
    }
    
}
