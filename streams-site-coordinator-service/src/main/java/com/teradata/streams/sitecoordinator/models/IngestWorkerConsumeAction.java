package com.teradata.streams.sitecoordinator.models;

public class IngestWorkerConsumeAction extends IngestWorkerAction {
    private StreamSourceConfig streamSourceConfig;
    private ShreddingConfig shreddingConfig;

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

    public static IngestWorkerConsumeAction from(Stream stream, String workerId) {
        IngestWorkerConsumeAction ingestWorkerConsumeAction = new IngestWorkerConsumeAction();
        ingestWorkerConsumeAction.setStreamId(stream.getId());
        ingestWorkerConsumeAction.setWorkerId(workerId);
        StreamSourceConfig streamSourceConfig = stream.getSourceConfig().copy();
        streamSourceConfig.setPartitonsForWorker(stream, workerId);
        ingestWorkerConsumeAction.setStreamSourceConfig(streamSourceConfig);
        ingestWorkerConsumeAction.setShreddingConfig(stream.getShreddingConfig());
        return ingestWorkerConsumeAction;
    }

    @Override
    public String getAction() {
	return "consume";
    }
}
