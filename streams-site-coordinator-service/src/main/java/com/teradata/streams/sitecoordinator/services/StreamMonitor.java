package com.teradata.streams.sitecoordinator.services;

import com.teradata.streams.sitecoordinator.exceptions.InvalidConfigException;
import com.teradata.streams.sitecoordinator.exceptions.ResourceNotFoundException;
import com.teradata.streams.sitecoordinator.exceptions.StreamRuntimeError;
import com.teradata.streams.sitecoordinator.models.Stream;

import java.util.Collection;

/**
 * Monitors and provides access to running Streams. This Service does not perform actions (start/stop/etc.) 
 * against a Stream, those are done in the SiteManager or StreamManager. The StreamMonitor also updates the 
 * Stream status depending on the consume stats from the workers. 
 */
public interface StreamMonitor {

    /**
     * Registers a new stream, assumes that the stream does not have an error
     * @param stream - Stream, non-null 
     */
    void registerStream(Stream stream);

    /**
     * Updates a stream's state, should be called whenever the state changes.
     * @param streamId Stream id, non-null
     * @param runtimeError New stream state
     */
    void updateStreamState(String streamId, StreamRuntimeError runtimeError);

    /**
     * Updates a stream's performance stats, should be called whenever these change (such as a 
     * successful export)
     * @param streamId Stream id, non-null
     * @param avgLatency Average latency (ms)
     * @param avgInternalLatency Average internal latency (ms)
     * @param maxLatency Max latency (ms)
     * @param throughput records per sec
     */
    void updateStreamStats(String streamId, long avgLatency, long avgInternalLatency, 
                           long maxLatency, double throughput);

    /**
     * Called on new Consume response from Ingest Worker
     * to update the Ingest-able records count in the Stream
     * @param streamId stream id
     * @param readyForIngestCount count of records ready for ingest
     * @param streamRuntimeError error if any during consume
     * @param errorMessage error message if any during consume
     * @throws InvalidConfigException when stream is absent
     */
    void updateConsumeStatus(String streamId, String workerId, int readyForIngestCount, 
                                           int errorsReadyForIngestCount, StreamRuntimeError streamRuntimeError, 
                                           String errorMessage) throws InvalidConfigException;
    
    /**
     * Retrieves a Stream based on the stream id
     * @param streamId Id of the Stream
     * @return Stream if it exists
     * @throws ResourceNotFoundException thrown if the stream does not exist
     */
    Stream getStream(String streamId) throws ResourceNotFoundException;

    /**
     * Returns a Collection of all the streams
     * @return Collection of Streams
     */
    Collection<Stream> getStreams();

    /**
     * Stops tracking the stream with the given stream id, should only be called when a stream is stopped
     * @param streamId Stream id, non-null
     */
    void removeStream(String streamId);

    /**
     * Check if a stream with the same id exists
     * @param streamId representing a stream
     * @return true if the StreamMonitor is already aware of the Stream
     */
    boolean isStreamExists(String streamId);

}
