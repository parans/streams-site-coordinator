package com.teradata.streams.sitecoordinator.ancillary;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

public class NoopRecordBatchTunerServiceImpl implements RecordBatchTunerService{

    @Value("${site-coordinator.site.worker.byte.buffer.queue.size:400}")
    private int maxBatchesPerWorker;

    @Override
    public void reportIngestStats(String streamId, long ingestLatencyMs, int batchesIngested) {
        //nop nothing to report
    }

    @Override
    public int getSuggestedBatchesPerWorker(String streamId) {
        return maxBatchesPerWorker;
    }

    @Override
    public void init() {
        //No op nothing to initialize
    }

    @Override
    public void shutDown() {
        //No op, Nothing to shutdown
    }
}
