package com.teradata.streams.sitecoordinator.services;


import com.teradata.streams.sitecoordinator.dto.stream.GetStreamStatusDTO;
import com.teradata.streams.sitecoordinator.dto.stream.StartStreamRequestDTO;
import com.teradata.streams.sitecoordinator.exceptions.InvalidConfigException;
import com.teradata.streams.sitecoordinator.exceptions.StreamRuntimeError;
import com.teradata.streams.sitecoordinator.models.Stream;
import com.teradata.streams.sitecoordinator.models.StreamStatus;

import java.util.List;

/**
 * Responsible for starting /Stopping stream
 * @author  av250051
 */
public interface StreamManager {
    /**
     * Idempotent call to provision stream resources and schedule stream actions
     * @param startStreamRequestDTO Start Stream Config
     */
    void startStream( StartStreamRequestDTO startStreamRequestDTO) throws InvalidConfigException;

    /**
     * Idempotent call to stop stream operations and de-provision stream resources
     * @param streamId Unique stream Id
     * @param state The state of the stream, should be STOPPED or ERROR
     */
    void stopStream(String streamId, StreamStatus.STATE state) throws InvalidConfigException;

    /**
     * Called on new Consume response from Ingest Worker
     * to update the Ingest-able records count in the Stream
     * @param streamId stream id
     * @param readyForIngestCount count of records ready for ingest
     * @param streamRuntimeError error if any during consume
     * @throws InvalidConfigException when stream is absent
     */
    void updateConsumeStatus(String streamId, int readyForIngestCount, int errorsReadyForIngestCount, StreamRuntimeError streamRuntimeError) throws InvalidConfigException;

    /**
     * Called by DataIngestQueryManager after Ingest Transfer to update the stream status
     * @param streamId of the stream in question
     * @param ingestedCount Number of records inserted reported by the SQLE in INSERT SELECT response
     * @param streamRuntimeError error if any during ingest in worker
     * @throws InvalidConfigException when stream is absent
     */
    void updateIngestStatus(String streamId, int ingestedCount, int ingestedErrorsCount, StreamRuntimeError streamRuntimeError) throws InvalidConfigException;

    /**
     * Requests Worker Orchestration Service to bring down the ingest worker instance
     * @param streamId The owner streamId
     * @param workerSystemId The worker System Id
     */
    void destroyIngestWorkerInstance(String streamId, String workerSystemId);

    /**
     * Handle stream runtime error
     * @param stream
     * @param runtimeError
     */
    void handleStreamError(Stream stream, StreamRuntimeError runtimeError);

    List<GetStreamStatusDTO> getStreams();
}
