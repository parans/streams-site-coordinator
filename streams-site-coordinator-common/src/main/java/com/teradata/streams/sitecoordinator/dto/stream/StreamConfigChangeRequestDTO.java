package com.teradata.streams.sitecoordinator.dto.stream;

import io.swagger.v3.oas.annotations.media.Schema;

import javax.validation.constraints.NotBlank;

@Schema(
        name = "StreamConfigChangeRequest",
        description = "Request for a stream's configuration change. Contains parameters to identify the change")
public class StreamConfigChangeRequestDTO {

    public enum ConfigChangeType {
        SCALE_IN, SCALE_OUT, AUTOSCALE_ENABLED, AUTOSCALE_DISABLED
    }

    @NotBlank(message = "streamId should not be blank")
    @Schema(name = "streamId",
            example = "6356ef02-6273-11eb-ae93-0242ac130002",
            description = "A unique ID representing the stream")
    private String streamId;

    @NotBlank(message = "version is a required field")
    @Schema(name = "version",
            description = "Version/ID of the configuration this request for change is based on",
            example = "an.arbitrary.string")
    private String version;

    @NotBlank(message = "operation is a required field")
    @Schema(name = "operation",
            description = "Requested operation",
            example = "SCALE_IN")
    private ConfigChangeType operation;

    @NotBlank(message = "target is a required field")
    @Schema(name = "target",
            description = "Requested change, e.g. number of desired workers for scale in/out operations",
            example = "7")
    private int target;

    @Schema(name = "reason",
            description = "(human readable) Explanation of the reason for the change",
            example = "overload for over xx minutes")
    private String reason;

    public String getStreamId() {
        return streamId;
    }

    public void setStreamId(String streamId) {
        this.streamId = streamId;
    }

    public String getVersion() {
        return version;
    }

    public void setVersion(String version) {
        this.version = version;
    }

    public ConfigChangeType getOperation() {
        return operation;
    }

    public void setOperation(ConfigChangeType operation) {
        this.operation = operation;
    }

    public int getTarget() {
        return target;
    }

    public void setTarget(int target) {
        this.target = target;
    }

    public String getReason() {
        return reason;
    }

    public void setReason(String reason) {
        this.reason = reason;
    }

    @Override
    public String toString() {
        return "StreamConfigChangeRequestDTO{" +
                "version='" + version + '\'' +
                ", operation='" + operation + '\'' +
                ", reason='" + reason + '\'' +
                ", target=" + target + '}';
    }
}
