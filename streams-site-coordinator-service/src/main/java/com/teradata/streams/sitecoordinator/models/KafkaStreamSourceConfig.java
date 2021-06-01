package com.teradata.streams.sitecoordinator.models;

import java.io.IOException;
import java.util.LinkedList;
import java.util.List;
import java.util.Map;
import com.teradata.streams.sitecoordinator.dto.stream.KafkaConnectionConfigDTO;
import com.teradata.streams.sitecoordinator.dto.stream.KafkaConsumerConfigDTO;
import com.teradata.streams.sitecoordinator.dto.stream.PartitionOffsetsDTO;
import com.teradata.streams.sitecoordinator.dto.stream.StartStreamRequestDTO;
import com.teradata.streams.sitecoordinator.dto.stream.StartStreamRequestDTO.SystemType;
import com.teradata.streams.sitecoordinator.util.JsonUtil;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class KafkaStreamSourceConfig extends StreamSourceConfig {
	private static final Logger logger = LoggerFactory.getLogger(KafkaStreamSourceConfig.class);
	private KafkaConnectionConfigDTO connectionConfig;
	private KafkaConsumerConfigDTO consumerConfig;
	
	public KafkaConnectionConfigDTO getConnectionConfig() {
		return connectionConfig;
	}
	public void setConnectionConfig(KafkaConnectionConfigDTO kafkaConnectionConfigDTO) {
		this.connectionConfig = kafkaConnectionConfigDTO;
	}
	public KafkaConsumerConfigDTO getConsumerConfig() {
		return consumerConfig;
	}
	public void setConsumerConfig(KafkaConsumerConfigDTO kafkaConsumerConfigDTO) {
		this.consumerConfig = kafkaConsumerConfigDTO;
	}
	@Override
	public void setPartitonsForWorker(Stream stream, String workerId) {
		StreamAllocationPlan streamAllocationPlan = stream.getStreamAllocationPlan();
		final List<String> partitionIds = streamAllocationPlan.allocatePartitions(workerId);
		List<PartitionOffsetsDTO> plist = new LinkedList<>();
		Map<String, String> currentIngestedOffsets = stream.getStreamStatus().getCurrentIngestedOffsets();
		partitionIds.forEach(p -> {
			if(currentIngestedOffsets.containsKey(p)) {
				PartitionOffsetsDTO pdto = new PartitionOffsetsDTO();
				pdto.setPartition(Integer.parseInt(p));
				pdto.setStartOffset(Long.parseLong(currentIngestedOffsets.get(p)));
				plist.add(pdto);
			}
		});
		getConsumerConfig().setPartitionOffsets(plist);
	}

	@Override
	public StreamSourceConfig copy() {
		KafkaStreamSourceConfig kafkaStreamSourceConfig = null;
		try {
			byte[] kafkaConnectionConfig = JsonUtil.serializeAsBytes(this.getConnectionConfig());
			byte[] kafkaConsumerConfig = JsonUtil.serializeAsBytes(this.getConsumerConfig());
			kafkaStreamSourceConfig = new KafkaStreamSourceConfig();
			kafkaStreamSourceConfig.setConnectionConfig(JsonUtil.deserialize(kafkaConnectionConfig, KafkaConnectionConfigDTO.class));
			kafkaStreamSourceConfig.setConsumerConfig(JsonUtil.deserialize(kafkaConsumerConfig, KafkaConsumerConfigDTO.class));
		} catch (IOException e) {
			logger.error("Clone failed:{}", e);
		}
		return kafkaStreamSourceConfig;
	}

	@Override
	public SystemType getSystemType() {
		return SystemType.KAFKA;
	}
	
	public static KafkaStreamSourceConfig from(StartStreamRequestDTO startStreamRequestDTO) {
		KafkaStreamSourceConfig kafkaStreamSourceConfig = new KafkaStreamSourceConfig();
		kafkaStreamSourceConfig.setConnectionConfig(startStreamRequestDTO.getKafkaConnectionConfig());
		kafkaStreamSourceConfig.setConsumerConfig(startStreamRequestDTO.getKafkaConsumerConfig());
		return kafkaStreamSourceConfig;
	}
}
