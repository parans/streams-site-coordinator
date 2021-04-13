package com.teradata.streams.sitecoordinator.models;

/**
 * Stop Ingest worker action
 */
public class IngestWorkerStopAction extends IngestWorkerAction {
    @Override
    public String getAction() {
        return "stop";
    }

    public IngestWorkerStopAction(String streamId,String workerId){
        this.setStreamId(streamId);
        this.setWorkerId(workerId);
    }
}
