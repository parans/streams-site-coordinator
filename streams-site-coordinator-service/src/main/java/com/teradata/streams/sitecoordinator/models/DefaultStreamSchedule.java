package com.teradata.streams.sitecoordinator.models;

import java.time.Duration;

public class DefaultStreamSchedule implements StreamSchedule{
    @Override
    public Duration getIngestFrequency() {
        return Duration.ofSeconds(15);
    }

    @Override
    public Integer priority() {
        return 9;
    }
}
