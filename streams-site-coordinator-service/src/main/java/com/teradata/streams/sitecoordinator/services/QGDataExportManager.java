package com.teradata.streams.sitecoordinator.services;

import com.teradata.streams.sitecoordinator.dto.stream.ColumnMetadataDTO;
import com.teradata.streams.sitecoordinator.dto.stream.QGTransferRequestDTO;
import com.teradata.streams.sitecoordinator.dto.stream.QGTransferResponseDTO;
import com.teradata.streams.sitecoordinator.dto.worker.IngestTransferTaskStatusDTO;
import com.teradata.streams.sitecoordinator.exceptions.IngestExecutionException;
import com.teradata.streams.sitecoordinator.exceptions.InvalidConfigException;
import com.teradata.streams.sitecoordinator.exceptions.InvalidStreamStateException;

import java.util.List;

/**
 * Manages the interactions between the Query Grid connector and Ingest Workers
 *
 * @author av250051
 */
public interface QGDataExportManager {
    /**
     * Worker update status for Transfer updates is provided to QGM Service.
     *
     * @param workerId                    Ingest worker Id
     * @param ingestTransferTaskStatusDTO status
     * @throws InvalidStreamStateException when the stream is not active
     * @throws InvalidConfigException      when stream is not configured
     * @throws IngestExecutionException    when ingest sequence fails
     */
    void accumulateTransferResult(String workerId, IngestTransferTaskStatusDTO ingestTransferTaskStatusDTO) throws IngestExecutionException, InvalidStreamStateException, InvalidConfigException;

    /**
     * This API is used by QGM Connector to request Site Coordinator to execute data transfer
     * Site Coordinator accomplishes this with help from Ingest workers
     * The request has a unique queryId which identifies the Transfer session
     * The request is repeatable
     * Site coordinator will reply with success,failure or in progress status.
     * The transfer session has a duration defined by "WriteTimeout". If write timeout expires then
     * subsequent requests for same queryId will result in an Error
     *
     * @param transferRequestDTO Data transfer request
     * @return Response for QG Connector for a request
     * @throws InvalidStreamStateException when the stream is not active
     * @throws InvalidConfigException      when stream is not configured
     * @throws IngestExecutionException    when ingest sequence fails
     */
    QGTransferResponseDTO executeTransferAndGetStatus(QGTransferRequestDTO transferRequestDTO) throws IngestExecutionException, InvalidStreamStateException, InvalidConfigException;

    /**
     * QG Connector uses this method to fetch the column metadata for a transfer
     *
     * @param streamId Unique Stream Id
     * @return Column metadata list
     * @throws InvalidStreamStateException when the stream is not active
     * @throws InvalidConfigException      when stream is not configured
     */
    List<ColumnMetadataDTO> getColumnMetadata(String streamId, boolean errorStream) throws InvalidStreamStateException, InvalidConfigException;
}
