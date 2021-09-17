package com.teradata.streams.sitecoordinator.services.impl;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.util.List;
import java.util.stream.Collectors;

import com.teradata.streams.api.common.internal.metrics.MetricEventDto;
import com.teradata.streams.sitecoordinator.services.MetricService;
import io.micrometer.core.instrument.MeterRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;

import com.teradata.streams.sitecoordinator.dto.stream.RecordFieldTranslationRuleDTO;
import com.teradata.streams.sitecoordinator.exceptions.IngestExecutionException;
import com.teradata.streams.sitecoordinator.exceptions.InvalidConfigException;
import com.teradata.streams.sitecoordinator.exceptions.InvalidConnectionStateException;
import com.teradata.streams.sitecoordinator.exceptions.StreamRuntimeError;
import com.teradata.streams.sitecoordinator.models.Stream;

@Service("errorIngestQueryManager")
public class ErrorIngestQueryManagerImpl extends AbstractIngestQueryManagerImpl {
    private static final Logger logger = LoggerFactory.getLogger(ErrorIngestQueryManagerImpl.class);

    @Autowired
    private MetricService metricService;

    public ErrorIngestQueryManagerImpl(MeterRegistry meterRegistry) {
        super(meterRegistry);
    }

    protected int executeIngest(Stream stream, Connection connection) throws InvalidConnectionStateException, IngestExecutionException {
        String streamId = stream.getErrorStreamId();

        logger.info("executeIngest() Begin - streamId: {}", streamId);
        // Create Query
        List<String> columnNames = stream
                .getRecordErrorHandlingConfig()
                .getTransformationRules()
                .stream()
                .map(RecordFieldTranslationRuleDTO::getTargetColumn)
                .collect(Collectors.toList());
        String databaseName = stream.getTargetTableConf().getDatabaseName();
        String tableName = stream.getRecordErrorHandlingConfig().getRecordErrorHandlingConfigDTO().getErrorTableName();
        String query = generateInsertSelectSQL(
                databaseName,
                tableName,
                streamId,
                columnNames);

        if (connection == null) {
            logger.error("Connection parameter is null - streamId: {}", streamId);
            throw new InvalidConnectionStateException("Connection parameter is null");
        }

        // Execute Update
        try(PreparedStatement preparedStatement  = connection.prepareStatement(query)) {
            // Blocking update - waits for all the ingest sequence to complete via QG - site coordinator - workers
            logger.info("executeIngest() -> preparedStatement.executeUpdate().. - streamId: {}", streamId);
            int rowsUpdated = preparedStatement.executeUpdate();
            logger.info("executeIngest() -> preparedStatement.executeUpdate() - streamId: {}, Records imported into error table: {}.{},  count: {}", streamId, databaseName, tableName, rowsUpdated);
            return rowsUpdated;
        } catch (SQLException sqlException) {
            throw new IngestExecutionException(String.format("Failed to execute Ingest - INSERT SELECT errorCode: %s, sqlState: %s",
                    sqlException.getErrorCode(),sqlException.getSQLState()), sqlException.getErrorCode(), sqlException);
        }
    }

    @Override
    protected void updateSteamIngestStatus(Stream stream, final int ingestedCount, StreamRuntimeError streamRuntimeError)
            throws InvalidConfigException {
        streamManager.updateIngestStatus(stream.getId(), 0, ingestedCount, streamRuntimeError);
    }

    @Override
    protected void postIngestMetrics(Stream stream, int ingestedCount) {
        logger.trace("Ingested {} error records", ingestedCount);
        MetricEventDto.MetricStatistic statistic =
                metricService.generateMetricStatistic(MetricServiceImpl.ERROR_COUNT_STATISTICS_KEY,
                        ingestedCount);

        MetricEventDto metricEventDto = metricService.generateMetricEventDto(stream.getId(), null, statistic);
        logger.trace("Posting ingestion metrics to Management plane {}", metricEventDto);
        metricService.postMetric(metricEventDto);
    }
}