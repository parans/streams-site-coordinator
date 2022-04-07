package com.teradata.streams.sitecoordinator.services.autoscaler;

/**
 * Data structure to hold stream performance state
 */
public class StreamState {
    private String  streamId;       // what stream
    private boolean active;
    private int     workers;
    private int     partitions;

    // timing info
    private long    timeStarted;
    private long    timeStartedThisConfiguration;

    /**
     * Constructor that takes common parameters
     * @param streamId
     */
    public StreamState(String streamId) {
        this.streamId = streamId;
    }

    public String getStreamId() {
        return streamId;
    }

    public boolean isActive() {
        return active;
    }

    public int getWorkers() {
        return workers;
    }

    public int getPartitions() {
        return partitions;
    }

    public long getTimeStarted() {
        return timeStarted;
    }

    public long getTimeStartedThisConfiguration() {
        return timeStartedThisConfiguration;
    }

    public void setStreamId(String streamId) {
        this.streamId = streamId;
    }

    public void setActive(boolean active) {
        this.active = active;
    }

    public void setWorkers(int workers) {
        this.workers = workers;
    }

    public void setPartitions(int partitions) {
        this.partitions = partitions;
    }

    public void setTimeStarted(long timeStarted) {
        this.timeStarted = timeStarted;
    }

    public void setTimeStartedThisConfiguration(long timeStartedThisConfiguration) {
        this.timeStartedThisConfiguration = timeStartedThisConfiguration;
    }
}
