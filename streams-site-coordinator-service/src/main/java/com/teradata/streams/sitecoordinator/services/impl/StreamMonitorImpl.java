package com.teradata.streams.sitecoordinator.services.impl;

import com.teradata.streams.sitecoordinator.exceptions.ResourceNotFoundException;
import com.teradata.streams.sitecoordinator.exceptions.StreamRuntimeError;
import com.teradata.streams.sitecoordinator.models.Stream;
import com.teradata.streams.sitecoordinator.models.StreamStatus;
import com.teradata.streams.sitecoordinator.services.StreamMonitor;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Tag;
import io.micrometer.core.instrument.Tags;
import org.apache.commons.lang3.mutable.MutableDouble;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import java.util.Arrays;
import java.util.Collection;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Monitors and provides access to running Streams. This Service does not perform actions (start/stop/etc.) 
 * against a Stream, those are done in the SiteManager or StreamManager. 
 */
@Component
public class StreamMonitorImpl implements StreamMonitor {
    
    private static final Logger logger = LoggerFactory.getLogger(StreamMonitorImpl.class);
    
    // Maps streamId -> Stream
    private final Map<String, Stream> streamByStreamIdMap;
    // Maps streamId -> StreamRuntimeError, used to find the stream id in the following map
    private final Map<String, StreamRuntimeError> streamRuntimeErrorByStreamId = new ConcurrentHashMap<>();
    
    // Maps runtimeError -> Set of stream ids that have the error
    private final Map<StreamRuntimeError, Set<String>> streamIdsByRuntimeError = new EnumMap<>(StreamRuntimeError.class);
    
    private final MeterRegistry meterRegistry;
    static final String METER_NAME_FORMAT = "streams.status.{}.counter";
    /**
     * Micrometer needs an object to track so this map holds the latency/throughput stats. 
     * The map contains: stream id -> (micrometer gauge name -> MutableDouble)
     * (e.g. stream123 -> {latency.avg -> 0.55})
     */
    private final Map<String, Map<String, MutableDouble>> perfStatsByStreamId = new ConcurrentHashMap<>();
    private static final String MICROMETER_MAX_LATENCY = "latency.max";
    private static final String MICROMETER_AVG_INTERNAL_LATENCY = "latency.internal.avg";
    private static final String MICROMETER_AVG_LATENCY = "latency.avg";
    private static final String MICROMETER_THROUGHPUT = "throughput";

    public StreamMonitorImpl(MeterRegistry meterRegistry) {
        Arrays.stream(StreamRuntimeError.values()).forEach(error -> {
            String metricName = METER_NAME_FORMAT.replace("{}", error.name().toLowerCase());
            Set<String> streamIds = meterRegistry.gaugeCollectionSize(metricName, Tags.empty(), 
                    ConcurrentHashMap.newKeySet());
            streamIdsByRuntimeError.put(error, streamIds);
        });
        this.meterRegistry = meterRegistry;
        this.streamByStreamIdMap = new ConcurrentHashMap<>();
    }

    /**
     * Registers a new stream, assumes that the stream does not have an error
     * @param stream - Stream, non-null 
     */
    @Override
    public void registerStream(Stream stream) {
        String streamId = stream.getId();
        logger.info("Registering stream {}", streamId);

        stream.getStreamStatus().getCurrentState().set(StreamStatus.STATE.NEW);
        // Add stream to map
        streamByStreamIdMap.put(streamId, stream);
        updateStreamState(streamId, StreamRuntimeError.NO_ERROR);
    }

    @Override
    public Stream getStream(String streamId) throws ResourceNotFoundException {
        if (!streamByStreamIdMap.containsKey(streamId)) {
            throw new ResourceNotFoundException("Stream not found, streamId: " + streamId);
        }
        return streamByStreamIdMap.get(streamId);
    }
    
    @Override
    public Collection<Stream> getStreams() {
        return streamByStreamIdMap.values();
    }

    /**
     * Updates a stream's state
     * @param streamId Stream id, non-null
     * @param runtimeError New stream state
     */
    @Override
    public void updateStreamState(String streamId, StreamRuntimeError runtimeError) {
        if (!isStreamExists(streamId)) {
            return;
        }
        
        // Remove the old state of this stream if it's present
        if (streamRuntimeErrorByStreamId.containsKey(streamId)) {
            StreamRuntimeError prevError = streamRuntimeErrorByStreamId.get(streamId);
            streamIdsByRuntimeError.get(prevError).remove(streamId);
        }
        
        StreamRuntimeError error = Objects.requireNonNullElse(runtimeError, StreamRuntimeError.NO_ERROR);
        streamRuntimeErrorByStreamId.put(streamId, error);
        streamIdsByRuntimeError.get(error).add(streamId);
        
        perfStatsByStreamId.computeIfAbsent(streamId, k -> {
            List<Tag> tags = List.of(Tag.of("stream.id", streamId));
            Map<String, MutableDouble> stats = new ConcurrentHashMap<>();
            stats.put(MICROMETER_MAX_LATENCY, meterRegistry.gauge(MICROMETER_MAX_LATENCY, tags, new MutableDouble()));
            stats.put(MICROMETER_AVG_INTERNAL_LATENCY,
                    meterRegistry.gauge(MICROMETER_AVG_INTERNAL_LATENCY, tags, new MutableDouble()));
            stats.put(MICROMETER_AVG_LATENCY, meterRegistry.gauge(MICROMETER_AVG_LATENCY, tags, new MutableDouble()));
            stats.put(MICROMETER_THROUGHPUT, meterRegistry.gauge(MICROMETER_THROUGHPUT, tags, new MutableDouble()));
            return stats;
        });
    }
    
    @Override
    public void updateStreamStats(String streamId, long avgLatency, long avgInternalLatency, long maxLatency, 
                                  double throughput) {
        if (!isStreamExists(streamId)) {
            return;
        }

        if (perfStatsByStreamId.containsKey(streamId)) {
            Map<String, MutableDouble> stats = perfStatsByStreamId.get(streamId);
            stats.get(MICROMETER_THROUGHPUT).setValue(throughput);
            stats.get(MICROMETER_AVG_LATENCY).setValue(avgLatency);
            stats.get(MICROMETER_AVG_INTERNAL_LATENCY).setValue(avgInternalLatency);
            stats.get(MICROMETER_MAX_LATENCY).setValue(maxLatency);
        }
    }

    @Override
    public void updateConsumeStatus(String streamId, String workerId, int readyForIngestCount, int errorsReadyForIngestCount,
                                    StreamRuntimeError streamRuntimeError, String errorMessage) {
        logger.info("Worker consume status - workerId: {}, readyForIngestCount: {}, streamRuntimeError: {}", 
                workerId, readyForIngestCount, streamRuntimeError);
        Stream stream = getStream(streamId);
        if (streamRuntimeError == null || streamRuntimeError == StreamRuntimeError.NO_ERROR) {
            Set<String> erredWorkers = stream.getConsumeErredWorkers();

            erredWorkers.remove(workerId);

            if (erredWorkers.isEmpty()) {
                StreamStatus streamStatus = stream.getStreamStatus();
                streamStatus.updateReadyForIngestRecordsCount(readyForIngestCount);
                streamStatus.updateReadyForIngestErrorRecordsCount(errorsReadyForIngestCount);
                streamStatus.setLastConsumeUpdateTime(System.currentTimeMillis());
                clearStreamError(stream, StreamRuntimeError.CONSUME_ERROR);
            }
        } else {
            stream.addConsumeErredWorker(workerId);
        }
    }
    
    /**
     * Stops tracking the stream with the given stream id, should be called when a stream is stopped
     * @param streamId Stream id, non-null
     */
    @Override
    public void removeStream(String streamId) {
        streamByStreamIdMap.remove(streamId);
        if (streamRuntimeErrorByStreamId.containsKey(streamId)) {
            StreamRuntimeError error = streamRuntimeErrorByStreamId.get(streamId);
            streamIdsByRuntimeError.get(error).remove(streamId);
            streamRuntimeErrorByStreamId.remove(streamId);
        }
        if (perfStatsByStreamId.containsKey(streamId)) {
            Map<String, MutableDouble> stats = perfStatsByStreamId.get(streamId);
            // Need to clear the references so that Micrometer stops tracking the metrics
            stats.clear();
            perfStatsByStreamId.remove(streamId);
        }
    }
    
    @Override
    public boolean isStreamExists(String streamId) {
        return streamByStreamIdMap.containsKey(streamId);
    }

    private void clearStreamError(Stream stream,StreamRuntimeError runtimeError){
        stream.getStreamStatus().clearRuntimeError(runtimeError);
    }

}
