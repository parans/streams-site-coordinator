package com.teradata.streams.sitecoordinator.dto.stream;

import io.swagger.v3.oas.annotations.media.Schema;

import java.util.List;

import javax.validation.Valid;
import javax.validation.constraints.NotBlank;
import javax.validation.constraints.NotNull;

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
    private KinesisConsumerConfigDTO kinesisConsumerOffsets;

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
            example = "[\n" +
                    "    {\n" +
                    "      \"required\": true,\n" +
                    "      \"targetColumn\": \"Event_Id\",\n" +
                    "      \"dataType\": \"VARCHAR\",\n" +
                    "      \"precision\": 0,\n" +
                    "      \"minLength\": 8,\n" +
                    "      \"maxLength\": 16,\n" +
                    "      \"scale\": 0,\n" +
                    "      \"propertyPath\": \"/Event_Id\",\n" +
                    "      \"format\": \"\"\n" +
                    "    },\n" +
                    "    {\n" +
                    "      \"required\": false,\n" +
                    "      \"targetColumn\": \"Venue_Id\",\n" +
                    "      \"maxValue\": 0,\n" +
                    "      \"dataType\": \"INTEGER\",\n" +
                    "      \"precision\": 4,\n" +
                    "      \"scale\": 0,\n" +
                    "      \"propertyPath\": \"/Venue_Id\",\n" +
                    "      \"format\": \"\",\n" +
                    "      \"minValue\": 100,\n" +
                    "      \"maxValue\": 5000\n" +
                    "    }]",
            description = "Data mapping rules to read source record fields and map their values to objects compatible with target table columns")
    private List<RecordFieldTranslationRuleDTO> transformationRules;

    @NotNull(message = "StartStreamRequest->streamRecordParsingConfig should not be null")
    @Valid
    @Schema(name = "streamRecordParsingConfig",
            description = "Configuration for parsing the stream record data to ingestable data format")
	private StreamRecordParsingConfigDTO streamRecordParsingConfig;

    @Valid
    @Schema(name = "recordErrorHandlingConfig",
            description = "Configuration for handling the failures in processing stream records")
    private RecordErrorHandlingConfigDTO recordErrorHandlingConfig;


    @Schema(name = "throughputConfig",
            description="Configuration to control the throughput of the stream")
    private ThroughputConfigDTO throughputConfig;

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

    @Override
    public String toString() {
        return "StartStreamRequestDTO{" +
                "streamId='" + streamId + '\'' +
                ", taskId='" + taskId + '\'' +
                ", sourceSystemType=" + sourceSystemType +
                ", kafkaConnectionConfig=" + kafkaConnectionConfig +
                ", kafkaConsumerConfig=" + kafkaConsumerConfig +
                ", kinesisConnectionConfig=" + kinesisConnectionConfig +
                ", kinesisConsumerOffsets=" + kinesisConsumerOffsets +
                ", teradataConnectionConf=" + teradataConnectionConf +
                ", targetTableConf=" + targetTableConf +
                ", transformationRules=" + transformationRules +
                ", streamRecordParsingConfig=" + streamRecordParsingConfig +
                ", recordErrorHandlingConfig=" + recordErrorHandlingConfig +
                ", throughputConfig=" + throughputConfig +
                '}';
    }

    public RecordErrorHandlingConfigDTO getRecordErrorHandlingConfig() {
        return recordErrorHandlingConfig;
    }

    public void setRecordErrorHandlingConfig(RecordErrorHandlingConfigDTO recordErrorHandlingConfig) {
        this.recordErrorHandlingConfig = recordErrorHandlingConfig;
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

    public KinesisConsumerConfigDTO getKinesisConsumerOffsets() {
        return kinesisConsumerOffsets;
    }

    public void setKinesisConsumerOffsets(KinesisConsumerConfigDTO kinesisConsumerOffsets) {
        this.kinesisConsumerOffsets = kinesisConsumerOffsets;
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

    public ThroughputConfigDTO getThroughputConfig() {
        return throughputConfig;
    }

    public void setThroughputConfig(ThroughputConfigDTO throughputConfig) {
        this.throughputConfig = throughputConfig;
    }
}
