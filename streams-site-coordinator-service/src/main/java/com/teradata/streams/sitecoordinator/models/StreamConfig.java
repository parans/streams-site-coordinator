package com.teradata.streams.sitecoordinator.models;

import java.util.List;
import java.util.Map;

public class StreamConfig {
	String sourceName;
	Map<String, String> properties;
	List<String> partitionIds;
	public String getSourceName() {
		return sourceName;
	}
	public void setSourceName(String sourceName) {
		this.sourceName = sourceName;
	}
	public Map<String, String> getProperties() {
		return properties;
	}
	public void setProperties(Map<String, String> properties) {
		this.properties = properties;
	}
	public List<String> getPartitionIds() {
		return partitionIds;
	}
	public void setPartitionIds(List<String> partitionIds) {
		this.partitionIds = partitionIds;
	}
	
	
}
