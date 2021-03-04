package com.teradata.streams.sitecoordinator.dto.stream;

import io.swagger.v3.oas.annotations.media.Schema;

import javax.validation.Valid;
import javax.validation.constraints.NotBlank;
import javax.validation.constraints.NotNull;
import java.util.List;

@Schema(
        name = "StartStreamRequest",
        description = "Stream Configuration containing details of records source," +
                " records destination and data mapping/validation rules")
@ValidStreamRequest
public class StartStreamRequestDTO {
    public enum SystemType {
        KAFKA, KINESIS
    }
    @NotBlank(message = "StartStreamRequest->streamId should not be blank")
    @Schema(name = "streamId",
            example = "6356ef02-6273-11eb-ae93-0242ac130002",
            description = "A unique ID representing the stream")
    private String streamId;

    @NotBlank(message = "StartStreamRequest->taskId should not be blank")
    @Schema(name = "taskId",
            example = "6356ef02-6273-11eb-ae93-0242ac130002",
            description = "Control Plane task Id that created this request")
    private String taskId;

    @NotNull(message = "StartStreamRequest->sourceSystemType should not be null")
    @Schema(name = "sourceSystemType",
            example = "KAFKA",
            description = "Source System Type KAFKA or KINESIS")
    private SystemType sourceSystemType;

    @Valid
    @Schema(name = "kafkaConnectionConfig",
            description = "Kafka Connection settings")
    private KafkaConnectionConfigDTO kafkaConnectionConfig;

    @Valid
    @Schema(name = "kafkaConsumerConfig",
            description = "Kafka Consumer topic and offsets configuration")
    private KafkaConsumerConfigDTO kafkaConsumerConfig;

    @Valid
    @Schema(name = "kinesisConnectionConfig",
            description = "Kinesis Connection settings")
    private KinesisConnectionConfigDTO kinesisConnectionConfig;

    @Valid
    @Schema(name = "kinesisConsumerOffsets",
            description = "Kinesis Consumer Offsets")
    private KinesisConsumerConfigDTO kinesisConsumerConfig;

    @NotNull(message = "StartStreamRequest->teradataConnectionConf should not be null")
    @Valid
    @Schema(name = "teradataConnectionConf",
            description = "Teradata DB Connection settings")
    private TeradataConnectionConfDTO teradataConnectionConf;

    @NotNull(message = "StartStreamRequest->targetTableConf should not be null")
    @Valid
    @Schema(name = "targetTableConf",
            description = "Table name and mapping rules")
    private TargetTableConfDTO targetTableConf;

    @NotNull(message = "StartStreamRequest->transformationRules should not be null")
    @Schema(name = "transformationRules",
            example = "[{\"allowBlank\":\"false\",\"dataTypeCode\":12,\"targetColumn\":    \"Event_Id\",\"maxValue\":0,\"dataType\":\"VARCHAR\",\"precision\":0,\"length\":50,\"scale\":0,\"propertyPath\":    \"event.Event_Id\",\"errorHandling\":\"use default value\",\"formatting\":\"\"},{\"allowBlank\":\"false\",\"dataTypeCode\":4,    \"targetColumn\":\"Venue_Id\",\"maxValue\":0,\"dataType\":\"INTEGER\",\"precision\":10,\"length\":0,\"scale\":0,    \"propertyPath\":\"event.Venue_Id\",\"errorHandling\":\"use default value\",\"formatting\":\"\"},    {\"allowBlank\":\"false\",\"dataTypeCode\":12,\"targetColumn\":\"First_Name\",\"maxValue\":0,\"dataType\":\"VARCHAR\"    ,\"precision\":0,\"length\":250,\"scale\":0,\"propertyPath\":\"event.First_Name\",\"errorHandling\":\"use default value\",    \"formatting\":\"\"}]",
            description = "Data mapping rules to read source record fields and map their values to objects compatible with target table columns")
    private List<RecordFieldTranslationRuleDTO> transformationRules;

    @NotNull(message = "StartStreamRequest->streamRecordParsingConfig should not be null")
    @Valid
    @Schema(name = "streamRecordParsingConfig",
            description = "Configuration for parsing the stream record data to ingestible data format")
    private StreamRecordParsingConfigDTO streamRecordParsingConfig;

    public String getStreamId() {
        return streamId;
    }

    public void setStreamId(String streamId) {
        this.streamId = streamId;
    }

    public String getTaskId() {
        return taskId;
    }

    public void setTaskId(String taskId) {
        this.taskId = taskId;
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

    public KafkaConsumerConfigDTO getKafkaConsumerConfig() {
        return kafkaConsumerConfig;
    }

    public void setKafkaConsumerConfig(KafkaConsumerConfigDTO kafkaConsumerConfig) {
        this.kafkaConsumerConfig = kafkaConsumerConfig;
    }

    public KinesisConnectionConfigDTO getKinesisConnectionConfig() {
        return kinesisConnectionConfig;
    }

    public void setKinesisConnectionConfig(KinesisConnectionConfigDTO kinesisConnectionConfig) {
        this.kinesisConnectionConfig = kinesisConnectionConfig;
    }

    public KinesisConsumerConfigDTO getKinesisConsumerConfig() {
        return kinesisConsumerConfig;
    }

    public void setKinesisConsumerConfig(KinesisConsumerConfigDTO kinesisConsumerConfig) {
        this.kinesisConsumerConfig = kinesisConsumerConfig;
    }

    public TeradataConnectionConfDTO getTeradataConnectionConf() {
        return teradataConnectionConf;
    }

    public void setTeradataConnectionConf(TeradataConnectionConfDTO teradataConnectionConf) {
        this.teradataConnectionConf = teradataConnectionConf;
    }

    public TargetTableConfDTO getTargetTableConf() {
        return targetTableConf;
    }

    public void setTargetTableConf(TargetTableConfDTO targetTableConf) {
        this.targetTableConf = targetTableConf;
    }

    public List<RecordFieldTranslationRuleDTO> getTransformationRules() {
        return transformationRules;
    }

    public void setTransformationRules(List<RecordFieldTranslationRuleDTO> transformationRules) {
        this.transformationRules = transformationRules;
    }

    public StreamRecordParsingConfigDTO getStreamRecordParsingConfig() {
        return streamRecordParsingConfig;
    }

    public void setStreamRecordParsingConfig(StreamRecordParsingConfigDTO streamRecordParsingConfig) {
        this.streamRecordParsingConfig = streamRecordParsingConfig;
    }

    @Override
    public String toString() {
        return "StartStreamRequestDTO{" +
                "streamId='" + streamId + '\'' +
                ", taskId='" + taskId + '\'' +
                ", sourceSystemType=" + sourceSystemType +
                ", kafkaConnectionConfig=" + kafkaConnectionConfig +
                ", kafkaConsumerConfig=" + kafkaConsumerConfig +
                ", kinesisConnectionConfig=" + kinesisConnectionConfig +
                ", kinesisConsumerConfig=" + kinesisConsumerConfig +
                ", teradataConnectionConf=" + teradataConnectionConf +
                ", targetTableConf=" + targetTableConf +
                ", transformationRules=" + transformationRules +
                ", streamRecordParsingConfig=" + streamRecordParsingConfig +
                '}';
    }
}
