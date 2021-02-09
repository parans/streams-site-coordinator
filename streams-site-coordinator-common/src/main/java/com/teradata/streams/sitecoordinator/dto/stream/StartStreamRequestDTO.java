package com.teradata.streams.sitecoordinator.dto.stream;

import io.swagger.v3.oas.annotations.media.Schema;

import javax.validation.Valid;
import javax.validation.constraints.NotBlank;
import javax.validation.constraints.NotNull;

@Schema(
        name = "StartStreamRequest",
        description = "Stream Configuration containing detials of records source, records destination and data mapping/validation rules")
@ValidStreamRequest
public class StartStreamRequestDTO {
    @NotBlank(message="StartStreamRequest->streamId should not be blank")
    @Schema(name = "streamId",
            example = "6356ef02-6273-11eb-ae93-0242ac130002",
            description = "A unique ID representing the stream")
    private String streamId;

    @NotBlank(message="StartStreamRequest->taskId should not be blank")
    @Schema(name = "taskId",
            example = "6356ef02-6273-11eb-ae93-0242ac130002",
            description = "Control Plane task Id that created this request")
    private String taskId;

    @NotNull(message="StartStreamRequest->sourceSystemType should not be null")
    @Schema(name = "sourceSystemType",
            example = "KAFKA",
            description = "Source System Type KAFKA or KINESIS")
    private SystemType sourceSystemType;

    @Valid
    @Schema(name = "kafkaConnectionConfig",
            description = "Kafka Connection settings")
    private KafkaConnectionConfigDTO kafkaConnectionConfig;

    @Valid
    @Schema(name = "kafkaConsumerOffsets",
            description = "Kafka Consumer Offsets")
    private KafkaConsumerOffsetsDTO kafkaConsumerOffsets;

    @Valid
    @Schema(name = "kinesisConnectionConfig",
            description = "Kinesis Connection settings")
    private KinesisConnectionConfigDTO kinesisConnectionConfig;

    @Valid
    @Schema(name = "kinesisConsumerOffsets",
            description = "Kinesis Consumer Offsets")
    private KinesisConsumerOffsetsDTO kinesisConsumerOffsets;

    @NotNull(message="StartStreamRequest->tDConnectionConfig should not be null")
    @Valid
    @Schema(name = "tDConnectionConfig",
            description = "Teradata DB Connection settings")
    private TDConnectionConfDTO tDConnectionConfig;

    @NotNull(message="StartStreamRequest->targetTableConfDTO should not be null")
    @Valid
    @Schema(name = "targetTableConfDTO",
            description = "Table name and mapping rules")
    private TargetTableConfDTO targetTableConfDTO;

    public String getStreamId() {
        return streamId;
    }

    public void setStreamId(String streamId) {
        this.streamId = streamId;
    }

    public SystemType getSourceSystemType() {
        return sourceSystemType;
    }

    public void setSourceSystemType(SystemType sourceSystemType) {
        this.sourceSystemType = sourceSystemType;
    }

    public KafkaConnectionConfigDTO getKafkaConnectionConfig() {
        return kafkaConnectionConfig;
    }

    public void setKafkaConnectionConfig(KafkaConnectionConfigDTO kafkaConnectionConfig) {
        this.kafkaConnectionConfig = kafkaConnectionConfig;
    }

    public KafkaConsumerOffsetsDTO getKafkaConsumerOffsets() {
        return kafkaConsumerOffsets;
    }

    public void setKafkaConsumerOffsets(KafkaConsumerOffsetsDTO kafkaConsumerOffsets) {
        this.kafkaConsumerOffsets = kafkaConsumerOffsets;
    }

    public TDConnectionConfDTO gettDConnectionConfig() {
        return tDConnectionConfig;
    }

    public void settDConnectionConfig(TDConnectionConfDTO tDConnectionConfig) {
        this.tDConnectionConfig = tDConnectionConfig;
    }

    public TargetTableConfDTO getTargetTableConfDTO() {
        return targetTableConfDTO;
    }

    public void setTargetTableConfDTO(TargetTableConfDTO targetTableConfDTO) {
        this.targetTableConfDTO = targetTableConfDTO;
    }

    public String getTaskId() {
        return taskId;
    }

    public void setTaskId(String taskId) {
        this.taskId = taskId;
    }

    public KinesisConnectionConfigDTO getKinesisConnectionConfig() {
        return kinesisConnectionConfig;
    }

    public void setKinesisConnectionConfig(KinesisConnectionConfigDTO kinesisConnectionConfig) {
        this.kinesisConnectionConfig = kinesisConnectionConfig;
    }

    public KinesisConsumerOffsetsDTO getKinesisConsumerOffsets() {
        return kinesisConsumerOffsets;
    }

    public void setKinesisConsumerOffsets(KinesisConsumerOffsetsDTO kinesisConsumerOffsets) {
        this.kinesisConsumerOffsets = kinesisConsumerOffsets;
    }

    @Override
    public String toString() {
        return "StartStreamRequestDTO{" +
                "streamId='" + streamId + '\'' +
                ", taskId='" + taskId + '\'' +
                ", sourceSystemType=" + sourceSystemType +
                ", kafkaConnectionConfig=" + kafkaConnectionConfig +
                ", kafkaConsumerOffsets=" + kafkaConsumerOffsets +
                ", kinesisConnectionConfig=" + kinesisConnectionConfig +
                ", kinesisConsumerOffsets=" + kinesisConsumerOffsets +
                ", tDConnectionConfig=" + tDConnectionConfig +
                ", targetTableConfDTO=" + targetTableConfDTO +
                '}';
    }
}
