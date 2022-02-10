package com.teradata.streams.sitecoordinator.dto.worker;

import com.teradata.streams.sitecoordinator.dto.stream.QGTransferRequestDTO;
import io.swagger.v3.oas.annotations.media.Schema;

import javax.validation.constraints.NotBlank;
import javax.validation.constraints.NotNull;
import java.util.Map;

@Schema(
        name = "IngestTransferTask",
        description = "Ingest worker's task definition to push/transfer records to query grid")
public class IngestTransferTaskDTO {

    @Override
    public String toString() {
        return "IngestTransferTaskDTO{" +
                "streamId='" + streamId + '\'' +
                ", taskId='" + taskId + '\'' +
                ", queryId='" + queryId + '\'' +
                ", configInfo='" + configInfo + '\'' +
                ", initiatorColumns='" + initiatorColumns + '\'' +
                ", queryGridConfiguration=" + queryGridConfiguration +
                ", maxRecordBatches=" + maxRecordBatches +
                '}';
    }

    public String getStreamId() {
        return streamId;
    }

    public void setStreamId(String streamId) {
        this.streamId = streamId;
    }

    @NotBlank
    @Schema(example = "6356ef02-6273-11eb-ae93-0242ac130002",
            description = "Unique Stream ID")
    private String streamId;

    @NotBlank
    @Schema(example = "6356ef02-6273-11eb-ae93-0242ac130002",
            description = "Unique Task ID")
    private String taskId;

    @NotBlank
    @Schema(example = "6356ef02-6273-11eb-ae93-0242ac130002",
            description = "A unique ID associated with the QueryGrid query")
    private String queryId;

    @NotBlank
    @Schema(name = "configInfo",
            example = "04c319af-1105-45df-8721-c556b5c1ced7;1f05e669-e58f-487c-8e4f-5be97dfe3f20;8fe3cb34-b805-43ba-ab07-b9ec94da0c5e;d7ab6189-f1f1-4e24-a0e6-48b15cb87e7f;dd8158d3-84bf-4353-ba8c-825889cbccac;;",
            description = "encoded string representing the query grid session configuration for transfer")
    private String configInfo;

    @NotBlank
    @Schema(name = "initiatorColumns",
            example = "\"[{\"t\":12,\"l\":12},{\"t\":4,\"l\":2},{\"t\":12,\"l\":12}]\"",
            description = "encoded string with json map of transfer column list")
    private String initiatorColumns;

    @NotNull
    @Schema(name = "queryGridConfiguration",
            example = "{\"loaderConnectorName\": \"\", \"defaultStringSize\": \"32000\",     \"enableLogging\": \"INFO\", \"shmPath\": \"/dev/shm/td_qg_ipc/5001/uds\"}",
            description = "Configuration for initiating communication with QG Fabric")
    private Map<String, String> queryGridConfiguration;

    @NotNull
    @Schema(name = "maxRecordBatches",
            example = "10",
            description = "maximum number of record batches to transfer")
    private Integer maxRecordBatches;

    public Map<String, String> getQueryGridConfiguration() {
        return queryGridConfiguration;
    }

    public void setQueryGridConfiguration(Map<String, String> queryGridConfiguration) {
        this.queryGridConfiguration = queryGridConfiguration;
    }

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

    public Integer getMaxRecordBatches() {
        return maxRecordBatches;
    }

    public void setMaxRecordBatches(Integer maxRecordBatches) {
        this.maxRecordBatches = maxRecordBatches;
    }

    public static IngestTransferTaskDTO from(QGTransferRequestDTO transferRequestDTO) {
        IngestTransferTaskDTO ingestTransferTaskDTO = new IngestTransferTaskDTO();
        ingestTransferTaskDTO.setTaskId(transferRequestDTO.getQueryId());
        ingestTransferTaskDTO.setQueryId(transferRequestDTO.getQueryId());
        ingestTransferTaskDTO.setInitiatorColumns(transferRequestDTO.getInitiatorColumns());
        ingestTransferTaskDTO.setConfigInfo(transferRequestDTO.getConfigInfo());
        ingestTransferTaskDTO.setStreamId(transferRequestDTO.getStreamId());
        ingestTransferTaskDTO.setQueryGridConfiguration(transferRequestDTO.getQueryGridConfiguration());
        return ingestTransferTaskDTO;
    }
}
