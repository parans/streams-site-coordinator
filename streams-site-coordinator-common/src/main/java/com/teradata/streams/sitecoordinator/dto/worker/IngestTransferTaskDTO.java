package com.teradata.streams.sitecoordinator.dto.worker;

import io.swagger.v3.oas.annotations.media.Schema;

import javax.validation.constraints.NotBlank;

@Schema(
        name = "IngestTransferTask",
        description = "Ingest worker's task definition to push/transfer records to query grid")
public class IngestTransferTaskDTO {
    @NotBlank
    @Schema(example = "6356ef02-6273-11eb-ae93-0242ac130002",
            description = "Unique Task ID")
    private String taskId;

    @NotBlank
    @Schema(example = "6356ef02-6273-11eb-ae93-0242ac130002",
            description = "A unique ID associated with the QueryGrid query")
    private String queryId;

    @NotBlank
    @Schema(example = "@TBD",
            description = "A string encoding the QueryGrid configuration, used as input when initializing the QueryGrid context on worker nodes")
    private String configInfo;

    @NotBlank
    @Schema(example = "@TBD",
            description = "A string encoding the column types expected by SQLE, used as input to the QueryGrid row converter initialized on worker nodes.")
    private String initiatorColumns;

    public String getTaskId() {
        return taskId;
    }

    public void setTaskId(String taskId) {
        this.taskId = taskId;
    }

    public String getQueryId() {
        return queryId;
    }

    public void setQueryId(String queryId) {
        this.queryId = queryId;
    }

    public String getConfigInfo() {
        return configInfo;
    }

    public void setConfigInfo(String configInfo) {
        this.configInfo = configInfo;
    }

    public String getInitiatorColumns() {
        return initiatorColumns;
    }

    public void setInitiatorColumns(String initiatorColumns) {
        this.initiatorColumns = initiatorColumns;
    }

}
