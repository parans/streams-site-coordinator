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
    private  enum KafkaSecurityProtocol {PLAINTEXT,SASL_PLAINTEXT,SSL,SASL_SSL}
    @NotBlank(message = "KafkaConnectionConfig->systemName should not be blank")
    @Schema(name = "systemName",
            example = "test-cluster",
            description = "Name of Kafka Cluster")
    private String systemName;

    @NotBlank(message = "KafkaConnectionConfig->bootstrapServers should not be blank")
    @Schema(name = "bootstrapServers",
            example = "sdl53252.labs.teradata.com:9092",
            description = "kafka bootstrap server list")
    private String bootstrapServers;

    @Schema(name = "saslMechanism",
            example = "PLAIN",
            defaultValue = "PLAIN",
            description = "value for sasl.mechanism connection property")
    private String saslMechanism;

    /**
     * @see {@linktourl https://kafka.apache.org/24/javadoc/org/apache/kafka/common/security/auth/SecurityProtocol.html}
     */
    @Schema(name = "securityProtocol",
            example = "SASL_PLAINTEXT",
            defaultValue = "SASL_PLAINTEXT",
            description = "Kafka security protocol ")
    private KafkaSecurityProtocol securityProtocol;

    @Schema(name = "username",
            example = "alice",
            description = "Username")
    private String username;

    @Schema(name = "password",
            example = "alice_secret",
            description = "Password")
    private String password;

    @Schema(name = "extraConnectionProperties",
            example = "{\"ssl.truststore.location\": \"/opt/certs/kafka.client.truststore.jks\"}",
            description = "Additional connection Properties")
    private Map<String, String> extraConnectionProperties;

    @Override
    public String toString() {
        return "KafkaConnectionConfigDTO{" +
                "systemName='" + systemName + '\'' +
                ", bootstrapServers='" + bootstrapServers + '\'' +
                ", saslMechanism='" + saslMechanism + '\'' +
                ", securityProtocol='" + securityProtocol + '\'' +
                ", username='" + username + '\'' +
                ", extraConnectionProperties=" + extraConnectionProperties +
                '}';
    }

    public String getSystemName() {
        return systemName;
    }

    public void setSystemName(String systemName) {
        this.systemName = systemName;
    }

    public String getBootstrapServers() {
        return bootstrapServers;
    }

    public void setBootstrapServers(String bootstrapServers) {
        this.bootstrapServers = bootstrapServers;
    }

    public String getSaslMechanism() {
        return saslMechanism;
    }

    public void setSaslMechanism(String saslMechanism) {
        this.saslMechanism = saslMechanism;
    }

    public KafkaSecurityProtocol getSecurityProtocol() {
        return securityProtocol;
    }

    public void setSecurityProtocol(KafkaSecurityProtocol securityProtocol) {
        this.securityProtocol = securityProtocol;
    }

    public String getUsername() {
        return username;
    }

    public void setUsername(String username) {
        this.username = username;
    }

    public String getPassword() {
        return password;
    }

    public void setPassword(String password) {
        this.password = password;
    }

    public Map<String, String> getExtraConnectionProperties() {
        return extraConnectionProperties;
    }

    public void setExtraConnectionProperties(Map<String, String> extraConnectionProperties) {
        this.extraConnectionProperties = extraConnectionProperties;
    }
}

