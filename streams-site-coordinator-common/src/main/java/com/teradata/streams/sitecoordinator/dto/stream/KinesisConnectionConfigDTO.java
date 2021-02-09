package com.teradata.streams.sitecoordinator.dto.stream;

import io.swagger.v3.oas.annotations.media.Schema;

import javax.validation.constraints.NotBlank;
import javax.validation.constraints.NotNull;
import java.util.Map;
// @TODO Convert properties to explicit attributes [https://jira.td.teradata.com/jira/browse/STREAMING-247]
@Schema(
        name = "KinesisConnectionConfig",
        description = "@TBD Configuration Parameters to establish connection with Kinesis")
public class KinesisConnectionConfigDTO {
    @NotBlank(message = "KinesisConnectionConfig->kafkaStreamName should not be blank")
    @Schema(name = "kafkaStreamName",
            example = "apple-valley_us-west-2.gcp",
            description = "Friendly Name to identify Kinesis Cluster")
    private String kafkaStreamName;

    @NotNull(message = "KinesisConnectionConfig->properties should not be null")
    @Schema(name = "properties",
            example = "{\"region\":\"us-west\"}",
            description = "Connection Properties")
    private Map<String, String> properties;

    @Override
    public String toString() {
        return "KinesisConnectionConfigDTO{" +
                "kafkaStreamName='" + kafkaStreamName + '\'' +
                ", properties=" + properties +
                '}';
    }

    public String getKafkaStreamName() {
        return kafkaStreamName;
    }

    public void setKafkaStreamName(String kafkaStreamName) {
        this.kafkaStreamName = kafkaStreamName;
    }

    public Map<String, String> getProperties() {
        return properties;
    }

    public void setProperties(Map<String, String> properties) {
        this.properties = properties;
    }
}
