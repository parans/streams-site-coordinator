package com.teradata.streams.sitecoordinator.services;

import com.teradata.streams.sitecoordinator.models.Stream;
import com.teradata.streams.sitecoordinator.models.StreamSchedule;

/**
 * Responsible for scheduling ingest tasks
 */
public interface DataImportScheduler {
    /**
     *
     * @param stream
     * @param streamSchedule
     */
    void submit(Stream stream, StreamSchedule streamSchedule);
}
