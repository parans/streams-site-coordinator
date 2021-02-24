package com.teradata.streams.sitecoordinator.models;

import java.util.Map;

public class IngestWorkerConsumeAction extends IngestWorkerAction {
	public StreamConfig streamConfig;
	public Map<String, String> offsets;
	
	//TODO: define shred config
	public Object shredConfig;
	
	public StreamConfig getStreamConfig() {
		return streamConfig;
	}
	public void setStreamConfig(StreamConfig streamConfig) {
		this.streamConfig = streamConfig;
	}
	public Map<String, String> getOffsets() {
		return offsets;
	}
	public void setOffsets(Map<String, String> offsets) {
		this.offsets = offsets;
	}
	public Object getShredConfig() {
		return shredConfig;
	}
	public void setShredConfig(Object shredConfig) {
		this.shredConfig = shredConfig;
	}
}
