package com.teradata.streams.sitecoordinator.services;

import com.teradata.streams.sitecoordinator.dto.stream.StartStreamRequestDTO;
import com.teradata.streams.sitecoordinator.exceptions.InvalidConfigException;
import com.teradata.streams.sitecoordinator.models.Stream;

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
     */
    void stopStream(String streamId) throws InvalidConfigException;

    /**
     * Called on new Consume response from Ingest Worker
     * to update the Ingest-able records count in the Stream
     * @param streamId
     * @param readyForIngestCount
     * @throws InvalidConfigException when stream is absent
     */
    void updateConsumeStatus(String streamId,int readyForIngestCount) throws InvalidConfigException;

    /**
     * Called by DataIngestQueryManager after Ingest Transfer to update the stream status
     * @param streamId of the stream in question
     * @param ingestStatus true if ingest was successful
     * @param ingestedCount Number of records inserted reported by the SQLE in INSERT SELECT response
     * @throws InvalidConfigException
     */
    void updateIngestStatus(String streamId, boolean ingestStatus,int ingestedCount) throws InvalidConfigException;

    /**
     * Called by DataIngestQueryManager before Ingest Transfer to  figure whether or not data is present in the stream
     * for ingestion
     * @param streamId of the stream in question
     * @return true if stream has data for ingestion
     * @throws InvalidConfigException when stream is absent
     */
    boolean isAvailableForIngest(String streamId) throws InvalidConfigException;
}
