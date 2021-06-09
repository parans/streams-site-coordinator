package com.teradata.streams.sitecoordinator.models;

public class IngestWorkerConsumeAction extends IngestWorkerAction {
    private StreamSourceConfig streamSourceConfig;
    private ShreddingConfig shreddingConfig;
    private boolean enableErrorRecords;

    public StreamSourceConfig getStreamSourceConfig() {
        return streamSourceConfig;
    }

    public void setStreamSourceConfig(StreamSourceConfig streamSourceConfig) {
        this.streamSourceConfig = streamSourceConfig;
    }

    public ShreddingConfig getShreddingConfig() {
        return shreddingConfig;
    }

    public void setShreddingConfig(ShreddingConfig shreddingConfig) {
        this.shreddingConfig = shreddingConfig;
    }

    public void setEnableErrorRecords(boolean enableErrorRecords) {
        this.enableErrorRecords = enableErrorRecords;
    }

    public boolean getEnableErrorRecords() {
        return this.enableErrorRecords;
    }

    public static IngestWorkerConsumeAction from(Stream stream, String workerId) {
        IngestWorkerConsumeAction ingestWorkerConsumeAction = new IngestWorkerConsumeAction();
        ingestWorkerConsumeAction.setStreamId(stream.getId());
        ingestWorkerConsumeAction.setWorkerId(workerId);
        StreamSourceConfig streamSourceConfig = stream.getSourceConfig().copy();
        streamSourceConfig.setPartitonsForWorker(stream, workerId);
        ingestWorkerConsumeAction.setStreamSourceConfig(streamSourceConfig);
        ingestWorkerConsumeAction.setShreddingConfig(stream.getShreddingConfig());

        ErrorRecordsConfig errorRecordsConfig = stream.getRecordErrorHandlingConfig();
        boolean enableErrorRecords = errorRecordsConfig != null 
                && errorRecordsConfig.getRecordErrorHandlingConfigDTO().getErrorTableName() != null;
        ingestWorkerConsumeAction.setEnableErrorRecords(enableErrorRecords);
        return ingestWorkerConsumeAction;
    }

    @Override
    public String getAction() {
	    return "consume";
    }
}
