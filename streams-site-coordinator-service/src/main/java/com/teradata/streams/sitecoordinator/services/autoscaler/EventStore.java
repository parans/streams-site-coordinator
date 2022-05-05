package com.teradata.streams.sitecoordinator.services.autoscaler;

import com.fasterxml.jackson.annotation.JsonAutoDetect;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.teradata.streams.common.utils.JsonUtil;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.HashMap;
import java.util.Map;

/**
 * Construct to preserve the history of events relevant to autoscaling algorithm
 *
 */
@JsonAutoDetect(fieldVisibility = JsonAutoDetect.Visibility.ANY)
public class EventStore {
    private static final Logger logger = LoggerFactory.getLogger(EventStore.class);
    private static final EventStore singleton = new EventStore((int)Dials.get(Dials.Value.HISTORY_DEPTH));

    private EventPayload[] storage;
    private Map<String, StreamState> streams;
    private Map<String, Integer> active;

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
        logger.debug("EventStore: constructor");
        this.capacity = capacity;
        this.current = 0;
        this.holding = 0;
        this.storage = new EventPayload[capacity];
        this.streams = new HashMap<>();
        this.active = new HashMap<>();

        logger.debug("EventStore: get Autoscaler");
        Autoscaler.get();
    }

    public void store(EventPayload event) {
        synchronized (storage) {
            storage[current] = event;
            current = (current + 1) % capacity;
            holding = Math.min(capacity, holding+1);
        }
        synchronized (streams) {
            String streamId = event.getStreamId();
            if (!streams.containsKey(streamId)) {
                streams.put(streamId, new StreamState(streamId));
            }
            StreamState state = streams.get(streamId);
            switch (event.getEvent()) {
                case STREAM_STARTED:
                    state.setActive(true);
                    state.setPartitions(event.getPartitions());
                    state.setWorkers(event.getWorkers());
                    state.setTimeStarted(event.getTimeStart());
                    state.setTimeStartedThisConfiguration(event.getTimeStart());
                    active.put(streamId, 1);
                    break;

                case STREAM_STOPPED:
                    state.setActive(false);
                    state.setTimeStartedThisConfiguration(event.getTimeStart());
                    active.remove(streamId);
                    break;
                case PERFORMANCE_DATA:
                    break;

                case CONFIG_CHANGED:
                    state.setWorkers(event.getWorkers());
                    state.setTimeStartedThisConfiguration(event.getTimeStart());
                    break;

                default:
                    break;
            }
        }
    }

    /**
     * Method to store stream starting event
     * @param streamId
     * @param partitions
     * @param workers
     */
    public static void onStreamStart(String streamId, int partitions, int workers) {
        logger.debug("EventStore:onStreamStart(). streamId: {}", streamId);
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
        logger.debug("EventStore:onStreamStop(). streamId: {}", streamId);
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
        logger.debug("EventStore:onStreamPerfData(). streamId: {}, bytes {}, took {}", streamId, bytes, (ended-started));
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
        logger.debug("EventStore:onStreamConfigChange(). streamId: {}, workers: {}", streamId, workers);
        EventPayload payload = new EventPayload(EventPayload.EVENT.CONFIG_CHANGED, streamId);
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

    /**
     * Returns the currents state of the EventStore (serialized)
     * (this is a DEBUG feature to be removed once deemed unnecessary)
     * @return
     * @throws JsonProcessingException
     */
    public String dump() throws JsonProcessingException {
        return JsonUtil.serializeAsString(this);
    }

    /**
     * Structure holding all the necessary inputs for getStats method
     */
    public static class GetStatsInput {
        private long depthRecent;
        private long depthShortTerm;
        private long depthLongTerm;

        public GetStatsInput() {
            this.depthRecent = Dials.get(Dials.Value.TIME_RECENT_MS);
            this.depthShortTerm = Dials.get(Dials.Value.TIME_SHORT_TERM_MS);
            this.depthLongTerm = Dials.get(Dials.Value.TIME_LONG_TERM_MS);
        }

        public long getDepthRecent() {
            return depthRecent;
        }

        public long getDepthShortTerm() {
            return depthShortTerm;
        }

        public long getDepthLongTerm() {
            return depthLongTerm;
        }
    }

    /**
     * Structure that holds performace data per stream
     */
    public static class GetStatsOutput {
        String streamId;
        int workers;
        int partitions;

        long dataRecent;    // # of bytes processed "recently"
        long dataShortTerm; // # of bytes processed "short term"
        long dataLongTerm;  // # of bytes processed "long term"
        long timeActive;    // time when the stream became active or changed configuration (# of workers)

        GetStatsOutput(String streamId, int workers, int partitions) {
            this.streamId = streamId;
            this.workers = workers;
            this.partitions = partitions;
        }
    }

    /**
     * Return payload at the given depth (offset off current)
     * (the method takes current & holding as arguments to allow independence from the state of the global EventStore)
     * @param current - index to be considered as 'current'
     * @param holding - count to be considered as 'holding'
     * @param depth - how many entries deep into the 'past' from 'current'
     * @return
     */
    private EventPayload getEntry(int current, int holding, int depth) {
        int index = (current + capacity - depth) % capacity;
        if (index > holding) {
            // we don't have that much data
            return null;
        }
        return storage[index];
    }

    /**
     * Returns statistical data related to a stream (identified by 'input' structure)
     * @param input
     * @param now
     * @return
     */
    public GetStatsOutput[] getStats(GetStatsInput input, long now) {
        if (active.size() == 0) {
            // no active streams - quit early
            return new GetStatsOutput[0];
        }

        // variables to hold shapshots of potentially volatile values
        int fixedCurrent;
        int fixesHolding;

        synchronized (storage) {
            fixedCurrent = this.current;
            fixesHolding = this.holding;
        }

        Map<String, GetStatsOutput> stats = new HashMap<>();
        synchronized (active) {
            for (String key : active.keySet()) {
                StreamState state = streams.get(key);
                stats.put(key, new GetStatsOutput(key, state.getWorkers(), state.getPartitions()));
            }
        }

        long recentTime    = now - input.getDepthRecent();
        long shortTermTime = now - input.getDepthShortTerm();
        long longTermTime  = now - input.getDepthLongTerm();

        boolean keepGoing = true;
        for (int depth = 1; keepGoing && depth < capacity; depth++) {
            EventPayload event = getEntry(fixedCurrent, fixesHolding, depth);
            if (event != null) {
                if (event.tooOld(longTermTime)) {
                    // we went too far into the past - time to stop
                    keepGoing = false;
                }
                getStreamStats(event, stats.get(event.getStreamId()), recentTime, shortTermTime);
            } else {
                keepGoing = false;
            }
        }

        return stats.values().toArray(new GetStatsOutput[0]);
    }

    private void getStreamStats(EventPayload event, GetStatsOutput output, long recentTime, long shortTermTime) {
        if (output != null && output.timeActive == 0) {
            switch (event.getEvent()) {
                case PERFORMANCE_DATA:
                    output.dataLongTerm += event.getBytes();
                    if (!event.tooOld(shortTermTime)) {
                        output.dataShortTerm += event.getBytes();
                    }
                    if (!event.tooOld(recentTime)) {
                        output.dataRecent += event.getBytes();
                    }
                    break;

                case STREAM_STARTED:
                    // we just found stream.start event - we should ignore what comes before this
                    output.timeActive = event.getTimeStart();
                    break;

                case CONFIG_CHANGED:
                    // found a change in configuration - time to quit
                    output.timeActive = event.getTimeStart();
                    break;

                default:
                    break;
            }
        }
    }
}
