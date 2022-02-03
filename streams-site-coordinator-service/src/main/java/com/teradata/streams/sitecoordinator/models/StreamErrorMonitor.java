package com.teradata.streams.sitecoordinator.models;

import com.teradata.streams.sitecoordinator.exceptions.StreamRuntimeError;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Tags;
import org.springframework.stereotype.Component;

import java.util.Arrays;
import java.util.EnumMap;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Monitors Streams' runtime errors (which includes NO_ERROR if the stream is ok)
 */
@Component
public class StreamErrorMonitor {

    // Maps streamId -> StreamRuntimeError, used to find the stream id in the following map
    private final Map<String, StreamRuntimeError> streamRuntimeErrorByStreamId = new ConcurrentHashMap<>();
    
    // Maps runtimeError -> Set of stream ids that have the error
    private final Map<StreamRuntimeError, Set<String>> streamIdsByRuntimeError = new EnumMap<>(StreamRuntimeError.class);
    
    static final String METER_NAME_FORMAT = "streams.status.{}.counter";

    public StreamErrorMonitor(MeterRegistry meterRegistry) {
        Arrays.stream(StreamRuntimeError.values()).forEach(error -> {
            String metricName = METER_NAME_FORMAT.replace("{}", error.name().toLowerCase());
            Set<String> streamIds = meterRegistry.gaugeCollectionSize(metricName, Tags.empty(), 
                    ConcurrentHashMap.newKeySet());
            streamIdsByRuntimeError.put(error, streamIds);
        });
    }

    /**
     * Registers a new stream, assumes that the stream does not have an error
     * @param streamId - Stream id, non-null 
     */
    public void registerRunningStream(String streamId) {
        updateStreamState(streamId, StreamRuntimeError.NO_ERROR);
    }

    /**
     * Updates a stream's state
     * @param streamId Stream id, non-null
     * @param runtimeError New stream state
     */
    public void updateStreamState(String streamId, StreamRuntimeError runtimeError) {
        // Remove the old state of this stream if it's present
        if (streamRuntimeErrorByStreamId.containsKey(streamId)) {
            StreamRuntimeError prevError = streamRuntimeErrorByStreamId.get(streamId);
            streamIdsByRuntimeError.get(prevError).remove(streamId);
        }
        
        StreamRuntimeError error = Objects.requireNonNullElse(runtimeError, StreamRuntimeError.NO_ERROR);
        streamRuntimeErrorByStreamId.put(streamId, error);
        streamIdsByRuntimeError.get(error).add(streamId);
    }

    /**
     * Stops tracking the stream with the given stream id, should be called when a stream is stopped
     * @param streamId Stream id, non-null
     */
    public void removeStreamState(String streamId) {
        if (streamRuntimeErrorByStreamId.containsKey(streamId)) {
            StreamRuntimeError error = streamRuntimeErrorByStreamId.get(streamId);
            streamIdsByRuntimeError.get(error).remove(streamId);
            streamRuntimeErrorByStreamId.remove(streamId);
        }
    }
    
}
