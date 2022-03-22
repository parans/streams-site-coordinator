package com.teradata.streams.sitecoordinator.services.autoscaler;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Construct to preserve the history of events relevant to autoscaling algorithm
 *
 */
public class EventStore {
    private static Logger logger = LoggerFactory.getLogger(EventStore.class);
    private static EventStore singleton = new EventStore((int)Dials.get(Dials.Value.HISTORY_DEPTH));

    private EventPayload[] storage;
    private int capacity;
    private int current;
    private int holding;

    /**
     * The accessor to the instance of EventStore
     * @return
     */
    public static EventStore get() {
        return singleton;
    }

    /**
     * A private constructor (to control/enforce single instance)
     * @param capacity
     */
    private EventStore(int capacity) {
        this.capacity = capacity;
        this.current = 0;
        this.holding = 0;
        this.storage = new EventPayload[capacity];
    }

    public void store(EventPayload event) {
        synchronized (storage) {
            storage[current] = event;
            current = (current + 1) % capacity;
            holding = Math.min(capacity, holding+1);
        }
    }

    /**
     * Method to store stream starting event
     * @param streamId
     * @param partitions
     * @param workers
     */
    public static void onStreamStart(String streamId, int partitions, int workers) {
        EventPayload payload = new EventPayload(EventPayload.EVENT.STREAM_STARTED, streamId);
        payload.setTimeStart(now());
        payload.setPartitions(partitions);
        payload.setWorkers(workers);

        get().store(payload);
    }

    /**
     * Method to store stream stopping event
     * @param streamId
     */
    public static void onStreamStop(String streamId) {
        EventPayload payload = new EventPayload(EventPayload.EVENT.STREAM_STOPPED, streamId);
        payload.setTimeStart(now());

        get().store(payload);
    }

    /**
     * Method to store performance data
     * @param streamId
     * @param started
     * @param ended
     * @param bytes
     * @param records
     */
    public static void onStreamPerfData(String streamId, long started, long ended, long bytes, long records) {
        EventPayload payload = new EventPayload(EventPayload.EVENT.PERFORMANCE_DATA, streamId);
        payload.setTimeStart(started);
        payload.setTimeEnd(ended);
        payload.setBytes(bytes);
        payload.setRecords(records);

        get().store(payload);
    }

    /**
     * Method to store a change in stream's configuration
     * @param streamId
     * @param workers
     */
    public static void onStreamConfigChange(String streamId, int workers) {
        EventPayload payload = new EventPayload(EventPayload.EVENT.STREAM_STOPPED, streamId);
        payload.setTimeStart(now());
        payload.setWorkers(workers);

        get().store(payload);
    }

    /**
     * Unified way to get current time
     * @return
     */
    public static long now() {
        return System.currentTimeMillis();
    }
}
