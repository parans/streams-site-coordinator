package com.teradata.streams.sitecoordinator.models;

import com.teradata.streams.sitecoordinator.dto.stream.StartStreamRequestDTO;

public class StreamModel {
	private StreamStatus streamStatus;
	private StreamSourceConfig streamSourceConfig;
	public StreamSourceConfig getStreamSourceConfig() {
		return streamSourceConfig;
	}

	public void setStreamSourceConfig(StreamSourceConfig streamSourceConfig) {
		this.streamSourceConfig = streamSourceConfig;
	}

	private StartStreamRequestDTO startStreamRequestDTO;

	public StreamStatus getStreamStatus() {
		return streamStatus;
	}

	public void setStreamStatus(StreamStatus streamStatus) {
		this.streamStatus = streamStatus;
	}

	public StartStreamRequestDTO getStartStreamRequestDTO() {
		return startStreamRequestDTO;
	}

	public void setStartStreamRequestDTO(StartStreamRequestDTO startStreamRequestDTO) {
		this.startStreamRequestDTO = startStreamRequestDTO;
	}

	public static StreamModel toStreamModel(StartStreamRequestDTO startStreamRequestDTO) {
		StreamModel streamModel = new StreamModel();
		streamModel.setStartStreamRequestDTO(startStreamRequestDTO);
		StreamSourceConfig ssc = null;
		if (startStreamRequestDTO.getSourceSystemType() == StartStreamRequestDTO.SystemType.KAFKA) {
			KafkaStreamSourceConfig kafssc = new KafkaStreamSourceConfig();
			kafssc.setSourceName(startStreamRequestDTO.getKafkaConnectionConfig().getSystemName());
			kafssc.setKafkaConnectionConfigDTO(startStreamRequestDTO.getKafkaConnectionConfig());
			kafssc.setKafkaConsumerConfigDTO(startStreamRequestDTO.getKafkaConsumerConfig());
			kafssc.setSourceSystemType(StartStreamRequestDTO.SystemType.KAFKA);
			streamModel.setStreamSourceConfig(kafssc);
		} else {
			KinesisStreamSourceConfig kssc = new KinesisStreamSourceConfig();
			kssc.setKinesisConnectionConfigDTO(startStreamRequestDTO.getKinesisConnectionConfig());
			kssc.setKinesisConsumerConfigDTO(startStreamRequestDTO.getKinesisConsumerConfig());
			kssc.setSourceSystemType(StartStreamRequestDTO.SystemType.KINESIS);
			streamModel.setStreamSourceConfig(kssc);
		}
		return streamModel;
	}
}
