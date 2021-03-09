package com.teradata.streams.sitecoordinator.models;

import java.time.Duration;

/**
 * Information to help Ingest Scheduler to prioritize and queue ingest tasks for a stream
 * @author  av250051
 */
public interface StreamSchedule {
    // Hint for scheduler
    Duration getIngestFrequency();
    // Priority 1-9  may be make it enum
    Integer priority();
}
