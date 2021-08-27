package com.teradata.streams.sitecoordinator.dto.stream;

import io.swagger.v3.oas.annotations.media.Schema;

import javax.validation.constraints.NotBlank;
import java.util.Map;

@Schema(
        name = "KinesisConnectionConfig",
        description = "Configuration Parameters to establish connection with Kinesis Data Streams")
public class KinesisConnectionConfigDTO {

    @NotBlank(message = "KinesisConnectionConfig -> roleArn should not be blank")
    @Schema(name = "roleArn",
            description = "ARN for the IAM role to be assumed for connecting to Kinesis",
            example = "arn:aws:iam::123456789012:role/KinesisRoleForTD")
    private String roleArn;

    @NotBlank(message = "KinesisConnectionConfig -> externalId should not be blank")
    @Schema(name = "externalId",
            description = "External ID is used in IAM role trust policy to designate who can assume the role",
            example = "12345")
    private String externalId;

    @NotBlank(message = "KinesisConnectionConfig -> region should not be blank")
    @Schema(name = "region",
            description = "Region",
            example = "us-west-2")
    private String region;

    @Schema(name = "properties",
            description = "Additional Connection Properties")
    private Map<String, String> properties;

    @Override
    public String toString() {
        return "KinesisConnectionConfigDTO{" +
                "roleArn='" + roleArn + '\'' +
                ", externalId='" + externalId + '\'' +
                ", region='" + region + '\'' +
                ", properties=" + properties +
                '}';
    }

    public String getRoleArn() {
        return roleArn;
    }

    public void setRoleArn(String roleArn) {
        this.roleArn = roleArn;
    }

    public String getExternalId() {
        return externalId;
    }

    public void setExternalId(String externalId) {
        this.externalId = externalId;
    }

    public String getRegion() {
        return region;
    }

    public void setRegion(String region) {
        this.region = region;
    }

    public Map<String, String> getProperties() {
        return properties;
    }

    public void setProperties(Map<String, String> properties) {
        this.properties = properties;
    }
}
