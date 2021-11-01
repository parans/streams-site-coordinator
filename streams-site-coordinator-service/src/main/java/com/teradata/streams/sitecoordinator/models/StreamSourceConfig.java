package com.teradata.streams.sitecoordinator.models;

import com.fasterxml.jackson.annotation.JsonIgnore;
import com.fasterxml.jackson.annotation.JsonSubTypes;
import com.fasterxml.jackson.annotation.JsonTypeInfo;
import com.teradata.streams.sitecoordinator.dto.stream.PartitionOffsetsDTO;
import com.teradata.streams.sitecoordinator.dto.stream.StartStreamRequestDTO.SystemType;
import com.fasterxml.jackson.annotation.JsonSubTypes.Type;

import java.util.LinkedList;
import java.util.List;
import java.util.Map;

@JsonTypeInfo(use = JsonTypeInfo.Id.NAME, include = JsonTypeInfo.As.EXISTING_PROPERTY, property = "systemType")
@JsonSubTypes({ @Type(value = KafkaStreamSourceConfig.class, name = "KAFKA"),
	@Type(value = KinesisStreamSourceConfig.class, name = "KINESIS") })
public abstract class StreamSourceConfig {
	protected SystemType systemType;

	public abstract SystemType getSystemType();

	public void setSystemType(SystemType systemType) {
		this.systemType = systemType;
	}
    
	public abstract void setPartitonsForWorker(Stream stream, String workerId);

	public List<PartitionOffsetsDTO> fetchPartitionListForWorker(Stream stream, String workerId) {
		StreamAllocationPlan streamAllocationPlan = stream.getStreamAllocationPlan();
		final List<String> partitionIds = streamAllocationPlan.allocatePartitions(workerId);
		List<PartitionOffsetsDTO> plist = new LinkedList<>();
		Map<String, String> lastCommittedOffsets = stream.getStreamStatus().getLastCommitedOffsets();
		partitionIds.forEach(p -> {
			if(lastCommittedOffsets.containsKey(p)) {
				PartitionOffsetsDTO pdto = new PartitionOffsetsDTO();
				pdto.setPartition(p);
				pdto.setStartOffset(lastCommittedOffsets.get(p));
				plist.add(pdto);
			}
		});

		return plist;
	}

	@JsonIgnore
	public abstract String getTopicName();

	public abstract StreamSourceConfig copy();
}
