package com.teradata.streams.sitecoordinator.services;


import com.teradata.streams.sitecoordinator.dto.stream.GetStreamStatusDTO;
import com.teradata.streams.sitecoordinator.dto.stream.StartStreamRequestDTO;
import com.teradata.streams.sitecoordinator.dto.stream.StreamingConfigDTO;
import com.teradata.streams.sitecoordinator.exceptions.InvalidConfigException;
import com.teradata.streams.sitecoordinator.exceptions.StreamRuntimeError;
import com.teradata.streams.sitecoordinator.models.Stream;

import java.util.List;
/**
 * Responsible for starting /Stopping stream
 * @author  av250051
 */
public interface StreamManager {

    /**
     * Provision stream resources and schedule stream actions.
     * @param startStreamRequestDTO Start Stream Config
     */
    void startStream(StartStreamRequestDTO startStreamRequestDTO);


    /**
     * Idempotent call to stop stream operations and de-provision stream resources
     * @param streamId Unique stream Id
     */
    void stopStream(String streamId) throws InvalidConfigException;

    /**
     * Called on new Consume response from Ingest Worker
     * to update the Ingest-able records count in the Stream
     * @param streamId stream id
     * @param readyForIngestCount count of records ready for ingest
     * @param streamRuntimeError error if any during consume
     * @param errorMessage error message if any during consume
     * @throws InvalidConfigException when stream is absent
     */
    void updateConsumeStatus(String streamId, String workerId, int readyForIngestCount, int errorsReadyForIngestCount, StreamRuntimeError streamRuntimeError, String errorMessage) throws InvalidConfigException;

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
     * @param errorMessage - error string
     */
    void handleStreamError(Stream stream, StreamRuntimeError runtimeError, String errorMessage);

    List<GetStreamStatusDTO> getStreams();

    /**
     * Performs/initialize requested changes for specified stream(s).
     * @param streamingConfigDTO Requested changes in Streams Configuration
     */
    void configureStreams(StreamingConfigDTO streamingConfigDTO);

    /**
     * Performs association between stream-if and worker.
     * @param streamId Requested changes in Streams Configuration
     * @param workerSystemId Requested changes in Streams Configuration
     */
    void onNewWorker(String streamId, String workerSystemId);
}
