package com.teradata.streams.sitecoordinator.services;

import com.teradata.streams.sitecoordinator.exceptions.StreamRuntimeError;

/**
 * Monitors a stream's state for metrics reporting.
 */
public interface StreamMonitor {

    /**
     * Registers a new stream, assumes that the stream does not have an error
     * @param streamId - Stream id, non-null 
     */
    void registerRunningStream(String streamId);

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
     * Stops tracking the stream with the given stream id, should be called when a stream is stopped
     * @param streamId Stream id, non-null
     */
    void removeStreamState(String streamId);

}
