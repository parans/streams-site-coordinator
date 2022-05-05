package com.teradata.streams.sitecoordinator.services.autoscaler;

import com.teradata.streams.sitecoordinator.dto.stream.StreamConfigChangeRequestDTO;
import com.teradata.streams.sitecoordinator.dto.stream.StreamingConfigDTO;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.*;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

/**
 * Autoscaler - output throughput-based implementation
 *
 */
public class Autoscaler {
    private static final Logger logger = LoggerFactory.getLogger(Autoscaler.class);
    private static final String SCALER_ID = "Autoscaler, v1.0";
    private static final String SCALER_REASON = "Throughput based observations";    // as opposed to e.g. "manual"
    private static final long MEGABYTE = 1024L * 1024L;
    private static final long HUNDRED_PERCENT = 100;

    private static Autoscaler singleton = new Autoscaler();

    private ExecutorService scaleOperationExecutor;

    private int maximumAllowedWorkersPerStream;
    private long[] maximumObservedThroughput;

    private long proximityPercents;
    private long afarPercents;

    private Random rng;

    private Set<String> enabledStreams;

    enum ACTION {
        NO_ACTION,  // no actions needed
        SCALE_OUT,  // scale out due to high throughput
        SCALE_IN,   // scale in due to low throughput
        JITTER_OUT, // scale out due to jitter process (periodically check if we can get more throughput)
        JITTER_IN   // scale in due to jitter process (periodically check if we can do the same with fewer workers)
    }

    /**
     * Accessor to the instance of the Autoscaler class
     * @return
     */
    public static Autoscaler get() {
        return singleton;
    }

    /**
     * Method to include the given stream in autoscaling process
     * @param streamId
     */
    public void enable(String streamId) {
        logger.debug("Autoscaler: enabling stream: {}", streamId);
        enabledStreams.add(streamId);
    }

    /**
     * Method to exclude the given stream from autoscaling process
     * @param streamId
     */
    public void disable(String streamId) {
        logger.debug("Autoscaler: disabling stream: {}", streamId);
        enabledStreams.remove(streamId);
    }

    /**
     * a private constructor to ensure single instance
     */
    private Autoscaler() {
        logger.debug("Autoscaler: constructor");
        this.scaleOperationExecutor = Executors.newFixedThreadPool(1);
        this.maximumAllowedWorkersPerStream = (int)Dials.get(Dials.Value.MAX_WORKERS_PER_STREAM);
        this.maximumObservedThroughput = new long[this.maximumAllowedWorkersPerStream + 1]; // 1-based array (not zero)

        // initial known values
        this.maximumObservedThroughput[1] = 4 * MEGABYTE;
        this.maximumObservedThroughput[2] = 6 * MEGABYTE;
        this.maximumObservedThroughput[3] = 7 * MEGABYTE;
        this.maximumObservedThroughput[4] = 8 * MEGABYTE;
        this.maximumObservedThroughput[5] = 9 * MEGABYTE;
        this.maximumObservedThroughput[6] = 10 * MEGABYTE;

        this.proximityPercents = Dials.get(Dials.Value.PROXIMITY_PERCENTS);
        this.afarPercents = Dials.get(Dials.Value.AFAR_PERCENTS);

        this.rng = new Random();

        this.enabledStreams = new HashSet<>();

        Callable<Boolean> scaleOperation = () -> {

            long timeLastCheck = 0;
            long period = Dials.get(Dials.Value.TIME_BETWEEN_EVAL_MS);

            try {
                logger.debug("Autoscaler: process started");
                while (true) {  // an endless loop that periodically gets stats from event-store and acts based on them

                    long now = EventStore.now();
                    long waitTime = (timeLastCheck + period) - now;

                    // wait if we need to
                    if (waitTime > 0) {
                        Thread.sleep(waitTime);
                    }

                    EventStore.GetStatsOutput[] stats = EventStore.get().getStats(new EventStore.GetStatsInput(), now);
                    timeLastCheck = now;
                    processStats(stats);
                    period = Dials.get(Dials.Value.TIME_BETWEEN_EVAL_MS);   // update timing info
                }
            } catch (Exception e) {
                logger.error("There was an exception during autoscaling", e);
            } finally {
                logger.debug("Autoscaler: process is terminated");
            }
            return true;
        };

        scaleOperationExecutor.submit(scaleOperation);

        logger.debug("Autoscaler: constructor done.");
    }

    /**
     * Process all the given streams, one by one
     * @param stats
     */
    private void processStats(EventStore.GetStatsOutput[] stats) {
        if (stats != null && stats.length > 0) {
            for (EventStore.GetStatsOutput stat : stats) {
                this.analyzeOneStream(stat);
            }
        }
    }

    /**
     * Is this particular stream should be autoscaled (or not)
     * @param streamId
     * @return
     */
    private boolean includedInAutoscaling(String streamId) {
        // as of now: the autoscaling is disabled by default and needs to be explicitly enabled per stream
        return enabledStreams.contains(streamId);
    }

    // see https://teraworks.teradata.com/display/TDMCLOUD/Autoscaling+algorithm#Autoscalingalgorithm-Anotherwaytolook...
    // for the description of the algorithm
    private void analyzeOneStream(EventStore.GetStatsOutput stream) {
        if (!includedInAutoscaling(stream.streamId)) {
            // this stream should not be auto-scaled -> exit
            return;
        }

        logger.debug("Autoscaler.analyzeOneStream: stream: {}, partitions {} - throughput: {} / {} / {}", stream.streamId, stream.partitions, stream.dataRecent, stream.dataShortTerm, stream.dataLongTerm);

        int maxWorkers = Math.min(stream.partitions, maximumAllowedWorkersPerStream);
        int workers = stream.workers;

        // maximum observed throughput
        long maxThroughput = Math.max(stream.dataRecent, Math.max(stream.dataShortTerm, stream.dataLongTerm));
        long maxObservedThroughputAtThisLayer = maximumObservedThroughput[workers];
        if (maxObservedThroughputAtThisLayer == 0) {
            // this is the first time we see so many/few workers - let's record this
            logger.debug("Autoscaler.analyzeOneStream: stream: {}, workers: {}, 1st throughput: {}", stream.streamId, workers, maxThroughput);
            maximumObservedThroughput[workers] = maxThroughput;
            return;
        }
        if (maxThroughput > maxObservedThroughputAtThisLayer) {
            logger.debug("Autoscaler.analyzeOneStream: stream: {}, workers: {}, updated throughput: {}", stream.streamId, workers, maxThroughput);
            maximumObservedThroughput[workers] = maxThroughput; // the latest observation exceeds previously observed value
        }

        long timeInThisLayer = EventStore.now() - stream.timeActive;    // how long the stream was in this configuration/layer (# of workers)
        ACTION action = getAction(stream.dataRecent, workers, maxWorkers, timeInThisLayer); // what (in)action should we take
        switch (action) {
            case SCALE_OUT:
            case JITTER_OUT:
                logger.debug("Autoscaler.analyzeOneStream: stream: {}, workers: {} - scaling out", stream.streamId, workers);
                scaleOut(stream.streamId, stream.workers);
                break;

            case SCALE_IN:
            case JITTER_IN:
                logger.debug("Autoscaler.analyzeOneStream: stream: {}, workers: {} - scaling in", stream.streamId, workers);
                scaleIn(stream.streamId, stream.workers);
                break;

            default:    // no-action
                break;
        }
    }

    /**
     * Procedure to perform "scale out" operation
     * @param streamId
     * @param currentWorkers
     */
    private void scaleOut(String streamId, int currentWorkers) {
        int delta = (int)Dials.get(Dials.Value.MAX_WORKERS_TO_EXPAND);
        StreamConfigChangeRequestDTO request = new StreamConfigChangeRequestDTO();
        request.setStreamId(streamId);
        request.setReason(SCALER_REASON);
        request.setOperation(StreamConfigChangeRequestDTO.ConfigChangeType.SCALE_OUT);
        request.setTarget(currentWorkers + delta);

        StreamingConfigDTO config = new StreamingConfigDTO();
        config.setScalerID(SCALER_ID);
        config.addStream(streamId, request);

        Bridge.configureStreams(config);
    }

    /**
     * Procedure to perform "scale in" operation
     * @param streamId
     * @param currentWorkers
     */
    private void scaleIn(String streamId, int currentWorkers) {
        int delta = (int)Dials.get(Dials.Value.MAX_WORKERS_TO_CONTRACT);
        StreamConfigChangeRequestDTO request = new StreamConfigChangeRequestDTO();
        request.setStreamId(streamId);
        request.setReason(SCALER_REASON);
        request.setOperation(StreamConfigChangeRequestDTO.ConfigChangeType.SCALE_IN);
        request.setTarget(currentWorkers - delta);

        StreamingConfigDTO config = new StreamingConfigDTO();
        config.setScalerID(SCALER_ID);
        config.addStream(streamId, request);

        Bridge.configureStreams(config);
    }

    /**
     * The action choosing method, where the appropriate (in)action is returned based on provided inputs
     * @param throughput
     * @param workers
     * @param maxWorkers
     * @param timeInThisLayer
     * @return
     */
    private ACTION getAction(long throughput, int workers, int maxWorkers, long timeInThisLayer) {
        long observedMaxThroughputAtThisLayer = maximumObservedThroughput[workers];
        logger.debug("Autoscaler:getAction. throughput {}, workers {}, maxWorkers {}, timeInThisLayer {}, observedMaxThroughputAtThisLayer {}", throughput, workers, maxWorkers, timeInThisLayer, observedMaxThroughputAtThisLayer);
        // check the conditions for scaling-out
        if (isNear(throughput, observedMaxThroughputAtThisLayer) && // we are near known max +
                (timeInThisLayer >= Dials.get(Dials.Value.TIME_BETWEEN_EXPANDS_MS) &&   // we were at the layer long enough +
                        (workers < maxWorkers))) {  // we can expand (haven't reached the max # of workers, so
            logger.debug("Autoscaler:getAction. command: SCALE_OUT: throughput: {}, observedMaxThroughputAtThisLayer: {}; timeInThisLayer: {}, workers: {}, maxWorkers: {}",
                    throughput, observedMaxThroughputAtThisLayer, timeInThisLayer, workers, maxWorkers);
            report();
            return ACTION.SCALE_OUT;
        }

        // check the conditions for scaling-in
        if ((workers > 1) &&    // we can scale in +
                (timeInThisLayer >= Dials.get(Dials.Value.TIME_BETWEEN_CONTACTS_MS))) { // we've been in this layer long enough
            long observedMaxThroughputAtPreviousLayer = maximumObservedThroughput[workers - 1];
            if (observedMaxThroughputAtPreviousLayer != 0) { // we have perf data for the previous layer
                if (throughput < observedMaxThroughputAtPreviousLayer) {
                    // there are more than one worker, it's been awhile, and current throughput fits intp prev layer, so
                    logger.debug("Autoscaler:getAction. command: SCALE_IN.a");
                    return ACTION.SCALE_IN;
                }
            } else {
                // we do not have perf data for the previous layer
                if (isAfar(throughput, observedMaxThroughputAtThisLayer)) {
                    // there are more than one worker, it's been awhile, and current throughput is kinda low, so
                    logger.debug("Autoscaler:getAction. command: SCALE_IN.b");
                    return ACTION.SCALE_IN;
                }
            }
        }

        // there was no clear evidence for scale in-or-out, let's see if it's time for jitter/mutation
        return getJitterAction(workers, maxWorkers, timeInThisLayer);
    }

    /**
     * So called "mutation" functionality: where if a stream was in the same state (# of workers) longer than specified
     * time, without hitting upper or lower boundaries of throughput - we perform a random scale in/out, to accomodate
     * to potentially changing external conditions.
     * @param workers
     * @param maxWorkers
     * @param timeInThisLayer
     * @return
     */
    private ACTION getJitterAction(int workers, int maxWorkers, long timeInThisLayer) {
        if (timeInThisLayer >= Dials.get(Dials.Value.TIME_BETWEEN_JITTER_MS)) {
            // no clear scale in-or-out, but it's time for some action
            if (workers == maxWorkers) {
                // we can only go "in"
                logger.debug("Autoscaler:getAction. command: JITTER_IN.a");
                return ACTION.JITTER_IN;
            } else if (workers == 1) {
                // we can only go "out"
                logger.debug("Autoscaler:getAction. command: JITTER_OUT.a");
                return ACTION.JITTER_OUT;
            } else {
                // pick "direction" at random
                if (this.rng.nextBoolean()) {
                    logger.debug("Autoscaler:getAction. command: JITTER_IN.b");
                    return ACTION.JITTER_IN;
                } else {
                    logger.debug("Autoscaler:getAction. command: JITTER_OUT.b");
                    return ACTION.JITTER_OUT;
                }
            }
        }

        logger.debug("Autoscaler:getAction. command: NO_ACTION");
        return ACTION.NO_ACTION;
    }

    /**
     * Function to determine proximity of two values
     * (see if the given value is within certain percents (of boundary) off the given boundary)
     * @param what
     * @param boundary
     * @return
     */
    private boolean isNear(long what, long boundary) {
        long delta = (boundary * proximityPercents) / HUNDRED_PERCENT;
        return Math.abs(boundary-what) <= delta;
    }

    /**
     * Function to determine proximity of two values
     * (see if the given value is outside certain percents (of boundary) off the given boundary)
     * @param what
     * @param boundary
     * @return
     */
    private boolean isAfar(long what, long boundary) {
        long delta = (boundary * afarPercents) / HUNDRED_PERCENT;
        return Math.abs(boundary-what) >= delta;
    }

    private void report() {
        logger.debug("Internal state of Autoscaler:");
        for (int workers = 1; workers < maximumObservedThroughput.length; workers++) {
            long maxThroughput = maximumObservedThroughput[workers];
            if (maxThroughput == 0) {
                continue;
            }
            long near = maxThroughput - (maxThroughput * proximityPercents) / HUNDRED_PERCENT;
            long afar = maxThroughput - (maxThroughput * afarPercents) / HUNDRED_PERCENT;
            logger.debug("    workers {}; max: {}; near: {}; afar: {}.", workers, maxThroughput, near, afar);
        }
    }
}
