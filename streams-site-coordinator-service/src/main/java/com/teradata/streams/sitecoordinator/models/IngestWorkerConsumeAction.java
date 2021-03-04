package com.teradata.streams.sitecoordinator.models;

import java.util.Map;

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
}
