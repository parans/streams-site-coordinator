package com.teradata.streams.sitecoordinator.services.impl;

import com.teradata.streams.sitecoordinator.dto.stream.RecordFieldTranslationRuleDTO;
import com.teradata.streams.sitecoordinator.exceptions.IngestExecutionException;
import com.teradata.streams.sitecoordinator.exceptions.InvalidConfigException;
import com.teradata.streams.sitecoordinator.models.Stream;
import com.teradata.streams.sitecoordinator.services.DBConnectionPool;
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
    
    public static final String DI_SCHEDULE_OFF = "DI_SCHEDULE_OFF";

    @Autowired
    private DBConnectionPool dbConnectionPool;

    @Autowired
    private StreamManager streamManager;

    //Code refers to DI_SCHEDULE_OFF flag, setting it to true turns off the scheduling logic
    
    @Override
    public void executeIngestQuery(Stream stream) throws IngestExecutionException, InvalidConfigException {
        String streamId = stream.getId();
        if(System.getenv(DI_SCHEDULE_OFF)!=null){
            logger.warn("DI_SCHEDULE_OFF flag is on , returning dummy success");
            return;
        }
        if (!streamManager.isAvailableForIngest(streamId)) {
            return;
        }
        logger.debug("executeIngestQuery() Begin - streamId: {}", streamId);
        long startTime = System.currentTimeMillis();
        boolean success = false;
        int ingestCount;
        try {
            // Run Transacted
            ingestCount = this.executeIngest(stream);
            success = true;
        } catch (Throwable thr) {
            logger.warn("Ingest task failed for the stream - streamId: {}", stream.getId(), thr);
            throw new IngestExecutionException("Ingest task failed", thr);
        } finally {
            logger.info(String.format("Completed method: %32s, status: %8s, durationMs: %8d",
                    "executeIngestQuery",
                    success ? "SUCCESS" : "FAILURE",
                    System.currentTimeMillis() - startTime));
        }
        // Update ingest status in stream
        streamManager.updateIngestStatus(streamId, success, ingestCount);
    }

    private String generateInsertSelectSQL(String databaseName, String tableName, String streamName, List<String> columnNames) {
        List<String> escapedColumnNamesList = new ArrayList<>();
        for (String columnName : columnNames) {
            String s = escapeObjectName(columnName);
            escapedColumnNamesList.add(s);
        }
        StringBuffer querySb = new StringBuffer();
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

    private int executeIngest(Stream stream) throws Exception {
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
        // Get Connection
        Connection connection = dbConnectionPool.getJDBCConnection(stream);
        if(connection == null){
            throw new Exception( "Failed to get JDBC connection for the stream");
        }
        // Execute Update
        try(PreparedStatement preparedStatement  = connection.prepareStatement(query)) {
            // Blocking update - waits for all the ingest sequence to complete via QG - site coordinator - workers
            logger.info("executeIngest() -> preparedStatement.executeUpdate()..");
            int rowsUpdated = preparedStatement.executeUpdate();
            logger.info("executeIngest() -> preparedStatement.executeUpdate() Records imported into table: {}.{},  count: {}", databaseName, tableName, rowsUpdated);
            return rowsUpdated;
        } catch (Throwable throwable) {
            logger.warn("Unable to execute INSERT SELECT query for stream- streamId: {}", streamId, throwable);
            throw new IngestExecutionException("Failed to execute Ingest", throwable);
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
