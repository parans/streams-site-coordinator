package com.teradata.streams.sitecoordinator.models;

import java.util.LinkedList;
import java.util.List;

import com.teradata.streams.sitecoordinator.dto.stream.KafkaConnectionConfigDTO;
import com.teradata.streams.sitecoordinator.dto.stream.KafkaConsumerConfigDTO;
import com.teradata.streams.sitecoordinator.dto.stream.PartitionOffsetsDTO;
import com.teradata.streams.sitecoordinator.dto.stream.StartStreamRequestDTO;
import com.teradata.streams.sitecoordinator.dto.stream.StartStreamRequestDTO.SystemType;

public class KafkaStreamSourceConfig extends StreamSourceConfig {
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
	public void setPartitons(List<String> partitons) {
		List<PartitionOffsetsDTO> plist = new LinkedList<>();
		partitons.forEach(p -> {
			PartitionOffsetsDTO pdto = new PartitionOffsetsDTO();
			pdto.setPartition(Integer.parseInt(p));
			pdto.setStartOffset(0L);
			plist.add(pdto);
		});
		getConsumerConfig().setPartitionOffsets(plist);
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
