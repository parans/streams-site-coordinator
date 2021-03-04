package com.teradata.streams.sitecoordinator.models;

import java.util.List;

import com.teradata.streams.sitecoordinator.dto.stream.StartStreamRequestDTO;

public class StreamSourceConfig {
	protected String sourceName;
	protected StartStreamRequestDTO.SystemType sourceSystemType;
	protected List<String> partitionIds;
	
    public List<String> getPartitionIds() {
		return partitionIds;
	}

	public void setPartitionIds(List<String> partitionIds) {
		this.partitionIds = partitionIds;
	}

	public StartStreamRequestDTO.SystemType getSourceSystemType() {
		return sourceSystemType;
	}

	public void setSourceSystemType(StartStreamRequestDTO.SystemType sourceSystemType) {
		this.sourceSystemType = sourceSystemType;
	}

	public String getSourceName() {
        return sourceName;
    }

    public void setSourceName(String sourceName) {
        this.sourceName = sourceName;
    }
}
