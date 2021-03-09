package com.teradata.streams.sitecoordinator.services;

import com.teradata.streams.sitecoordinator.models.Stream;
import com.teradata.streams.sitecoordinator.models.StreamAllocationPlan;
import com.teradata.streams.sitecoordinator.models.StreamSchedule;

/**
 * Provides interface for APIs to interact with Streams
 * Manages the health of Streams
 * @author  av250051
 */
public interface SiteManager {

    /**
     *
     * Registers a Stream and Stream Allocation Plan
     * + schedules various ingest tasks for the Stream
     * + TODO occasionally logs metrics about the Steam Data Transfers
     *
     * @param stream  New Stream
     * @param streamAllocationPlan Stream Allocation Plan
     * @param streamSchedule  Ingest Schedule for getting ingest frequency
     */
    void registerStream(Stream stream, StreamAllocationPlan streamAllocationPlan, StreamSchedule streamSchedule);

    /**
     *
     * @param streamId Unique Stream Id
     * @return Instance of Stream wit stream Id
     * @throws Exception if Stream is not Found
     */
    Stream getStream(String streamId) throws  Exception;

}
