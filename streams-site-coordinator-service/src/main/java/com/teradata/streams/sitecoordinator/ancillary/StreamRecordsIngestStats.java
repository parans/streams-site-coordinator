package com.teradata.streams.sitecoordinator.ancillary;

/**
 * StreamRecordsIngestStats encapsulates ingest latency
 * and number of recordBatches ingested. The timestamp is
 * the timestamp at which the above stats were reported
 */
public class StreamRecordsIngestStats {
    private long latencyMs;
    private int recordBatches;
    private long timestampMs;

    public StreamRecordsIngestStats(long latencyMs, int recordBatches, long timestampMs) {
        this.latencyMs = latencyMs;
        this.recordBatches = recordBatches;
        this.timestampMs = timestampMs;
    }

    public void setRecordBatches(int recordBatches) {
        this.recordBatches = recordBatches;
    }

    public void setLatencyMs(long latencyMs) {
        this.latencyMs = latencyMs;
    }

    public long getLatencyMs() {
        return latencyMs;
    }

    public int getRecordBatches() {
        return recordBatches;
    }

    public long getTimestampMs() {
        return timestampMs;
    }

    public void setTimestampMs(long timestampMs) {
        this.timestampMs = timestampMs;
    }
}
