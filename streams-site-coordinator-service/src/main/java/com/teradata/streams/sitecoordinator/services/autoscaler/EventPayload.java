package com.teradata.streams.sitecoordinator.services.autoscaler;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Data structure to hold payload info for the various events
 * (one struct to hold all the data relevant for given EVENT)
 */
public class EventPayload {
    private static Logger logger = LoggerFactory.getLogger(EventPayload.class);

    public enum EVENT {
        STREAM_STARTED,
        STREAM_STOPPED,
        CONFIG_CHANGED,
        PERFORMANCE_DATA
    }

    private EVENT   event;          // what kind of event

    private String  streamId;       // what stream

    // runtime information
    private String  version;        // version of the configuration
    private int     workers;        // # of active workers
    private int     partitions;     // # of partitions the stream has

    // timing info
    private long    timeStart;      // time when operation started
    private long    timeEnd;        // time when operation completed (if applicable)

    // performance data
    private long    bytes;          // bytes transferred (if applicable)
    private long    records;        // records affected (if applicable)

    /**
     * COnstructor that takes common parameters
     * @param event
     * @param streamId
     */
    public EventPayload(EVENT event, String streamId) {
        this.event = event;
        this.streamId = streamId;
    }

    public String getStreamId() {
        return this.streamId;
    }

    public void setStreamId(String streamId) {
        this.streamId = streamId;
    }

    public void setVersion(String version) {
        this.version = version;
    }

    public void setWorkers(int workers) {
        this.workers = workers;
    }

    public void setPartitions(int partitions) {
        this.partitions = partitions;
    }

    public void setTimeStart(long timeStart) {
        this.timeStart = timeStart;
    }

    public void setTimeEnd(long timeEnd) {
        this.timeEnd = timeEnd;
    }

    public void setBytes(long bytes) {
        this.bytes = bytes;
    }

    public void setRecords(long records) {
        this.records = records;
    }

}
