package com.teradata.streams.sitecoordinator.services.impl;

import com.teradata.streams.sitecoordinator.dto.stream.RecordFieldTranslationRuleDTO;
import com.teradata.streams.sitecoordinator.exceptions.IngestExecutionException;
import com.teradata.streams.sitecoordinator.exceptions.InvalidConfigException;
import com.teradata.streams.sitecoordinator.exceptions.InvalidConnectionStateException;
import com.teradata.streams.sitecoordinator.exceptions.StreamRuntimeError;
import com.teradata.streams.sitecoordinator.models.Stream;
import com.teradata.streams.sitecoordinator.services.DataIngestQueryManager;
import com.teradata.streams.sitecoordinator.services.StreamManager;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.stream.Collectors;

@Service
public class DataIngestQueryManagerImpl implements DataIngestQueryManager {
    private static final Logger logger = LoggerFactory.getLogger(DataIngestQueryManagerImpl.class);

    @Autowired
    private StreamManager streamManager;

    @Override
    public void executeIngestQuery(Stream stream, Connection connection) throws InvalidConfigException {
        String streamId = stream.getId();
        logger.debug("executeIngestQuery() Begin - streamId: {}", streamId);
        long startTime = System.currentTimeMillis();
        boolean success = false;
        int ingestCount = -1;
        StreamRuntimeError streamRuntimeError = null;
        try {
            if (!streamManager.isAvailableForIngest(streamId)) {
                return;
            }
            // Run Transacted
            ingestCount = this.executeIngest(stream, connection);
            success = true;
            // @TODO 634 - push to Management Plane
        } catch (InvalidConfigException invalidConfigException) {
            // This exception means that the Stream is not currently configured
            throw invalidConfigException;
        } catch (InvalidConnectionStateException invalidConnectionStateException) {
            logger.warn("Ingest task failed - streamId: {}", streamId,invalidConnectionStateException);
            streamRuntimeError = StreamRuntimeError.CONNECTION_ERROR;
        } catch (IngestExecutionException ingestExecutionException) {
            logger.warn("Ingest task failed - streamId: {}", streamId,ingestExecutionException);
            streamRuntimeError = StreamRuntimeError.INGEST_ERROR;
        } catch (Throwable throwable) {
            logger.warn("Ingest task failed with unchecked exception- streamId: {}", streamId,throwable);
            streamRuntimeError = StreamRuntimeError.UNCHECKED_ERROR;
        } finally {
            logger.info(String.format("Completed method: %32s, status: %8s, durationMs: %8d",
                    "executeIngestQuery",
                    success ? "SUCCESS" : "FAILURE",
                    System.currentTimeMillis() - startTime));
        }
        // Update ingest status in stream
        streamManager.updateIngestStatus(streamId, ingestCount,streamRuntimeError);
    }

    private String generateInsertSelectSQL(String databaseName, String tableName, String streamName, List<String> columnNames) {
        List<String> escapedColumnNamesList = new ArrayList<>();
        for (String columnName : columnNames) {
            String s = escapeObjectName(columnName);
            escapedColumnNamesList.add(s);
        }
        StringBuilder querySb = new StringBuilder();
        querySb
                .append("INSERT INTO ")
                .append(escapeObjectName(databaseName))
                .append(".")
                .append(escapeObjectName(tableName))
                .append(" (")
                .append(String.join(", ", escapedColumnNamesList))
                .append(") ")
                .append("SELECT ")
                .append(String.join(", ",escapedColumnNamesList))
                .append(" FROM ")
                .append(escapeObjectName(streamName))
                .append("@")
                .append(escapeObjectName("stream_server"));
        logger.debug("Insert Select Query - {}", querySb);
        return querySb.toString();
    }

    private int executeIngest(Stream stream, Connection connection) throws InvalidConnectionStateException, IngestExecutionException {
        String streamId = stream.getId();

        logger.info("executeIngest() Begin - streamId: {}", streamId);
        // Create Query
        String databaseName = stream.getTargetTableConf().getDatabaseName();
        String tableName = stream.getTargetTableConf().getTableName();
        List<String> columnNames = stream
                .getShreddingConfig()
                .getTransformationRules()
                .stream()
                .map(RecordFieldTranslationRuleDTO::getTargetColumn)
                .collect(Collectors.toList());
        String query = generateInsertSelectSQL(
                stream.getTargetTableConf().getDatabaseName(),
                stream.getTargetTableConf().getTableName(),
                streamId,
                columnNames);

        if(connection == null){
            throw new InvalidConnectionStateException( "Connection parameter is null");
        }
        // Execute Update
        try(PreparedStatement preparedStatement  = connection.prepareStatement(query)) {
            // Blocking update - waits for all the ingest sequence to complete via QG - site coordinator - workers
            logger.info("executeIngest() -> preparedStatement.executeUpdate()..");
            int rowsUpdated = preparedStatement.executeUpdate();
            logger.info("executeIngest() -> preparedStatement.executeUpdate() Records imported into table: {}.{},  count: {}", databaseName, tableName, rowsUpdated);
            return rowsUpdated;
        } catch (SQLException sqlException) {
            throw new IngestExecutionException(String.format("Failed to execute Ingest - INSERT SELECT errorCode: %s, sqlState: %s",
                    sqlException.getErrorCode(),sqlException.getSQLState()), sqlException);
        }

    }

    private static final String DOUBLE_QUOTE = "\"";
    private static final String TWO_DOUBLE_QUOTES = "\"\"";

    /**
     * This method is used to escape embedded double-quotes in object names based on Teradata's convention
     */
    public static String escapeObjectName(String unsafeObjectName) {
        return unsafeObjectName != null ? DOUBLE_QUOTE + unsafeObjectName.replaceAll(DOUBLE_QUOTE, TWO_DOUBLE_QUOTES) + DOUBLE_QUOTE : null;
    }

}
