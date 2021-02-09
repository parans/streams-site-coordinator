package com.teradata.streams.sitecoordinator.dto.stream;

import io.swagger.v3.oas.annotations.media.Schema;

import javax.validation.constraints.NotBlank;
import javax.validation.constraints.NotNull;
import java.util.Map;

// @TODO Convert properties to explicit attributes [https://jira.td.teradata.com/jira/browse/STREAMING-247]

@Schema(
        name = "KafkaConnectionConfig",
        description = "Configuration Parameters to establish connection with Kafka")
public class KafkaConnectionConfigDTO {
    @NotBlank(message = "KafkaConnectionConfig->clusterName should not be blank")
    @Schema(name = "clusterName",
            example = "apple-valley_us-west-2.gcp",
            description = "Human Friendly Name to identify Kafka Cluster")
    private String clusterName;

    @NotNull(message = "KafkaConnectionConfig->properties should not be null")
    @Schema(name = "properties",
            example = "{\"socket.connection.setup.timeout.max.ms\": \"5000\", \"bootstrap.servers\":     \"localhost:9093\", \"security.protocol\": \"SASL_SSL\", \"sasl.jaas.config\":     \"org.apache.kafka.common.security.plain.PlainLoginModule required username=\\\"alice\\\" password=\\\"alice-secret\\\";\",     \"ssl.truststore.location\": \"~/opt/certs/kafka.client.truststore.jks\",     \"sasl.mechanism\": \"PLAIN\",     \"ssl.truststore.password\": \"changeit\"}",
            description = "Connection Properties")
    private Map<String, String> properties;

    public String getClusterName() {
        return clusterName;
    }

    public void setClusterName(String clusterName) {
        this.clusterName = clusterName;
    }

    public Map<String, String> getProperties() {
        return properties;
    }

    public void setProperties(Map<String, String> properties) {
        this.properties = properties;
    }
}
