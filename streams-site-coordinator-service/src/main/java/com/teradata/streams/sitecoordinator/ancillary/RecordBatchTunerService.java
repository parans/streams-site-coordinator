package com.teradata.streams.sitecoordinator.ancillary;

public interface RecordBatchTunerService {

    void reportIngestStats(String streamId, long ingestLatencyMs, int batchesIngested);

    int getSuggestedBatchesPerWorker(String streamId);

    void init();

    void shutDown();
}
