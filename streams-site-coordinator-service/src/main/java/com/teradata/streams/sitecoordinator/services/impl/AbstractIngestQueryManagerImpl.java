package com.teradata.streams.sitecoordinator.services.impl;

import java.sql.Connection;
import java.util.ArrayList;
import java.util.List;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;

import com.teradata.streams.sitecoordinator.exceptions.IngestExecutionException;
import com.teradata.streams.sitecoordinator.exceptions.InvalidConfigException;
import com.teradata.streams.sitecoordinator.exceptions.InvalidConnectionStateException;
import com.teradata.streams.sitecoordinator.exceptions.StreamRuntimeError;
import com.teradata.streams.sitecoordinator.models.Stream;
import com.teradata.streams.sitecoordinator.services.DataIngestQueryManager;
import com.teradata.streams.sitecoordinator.services.StreamManager;

public abstract class AbstractIngestQueryManagerImpl implements DataIngestQueryManager {
    
    private static final Logger logger = LoggerFactory.getLogger(AbstractIngestQueryManagerImpl.class);
    
    private static final String DOUBLE_QUOTE = "\"";
    private static final String TWO_DOUBLE_QUOTES = "\"\"";
    
    @Value("${site-coordinator.stream.db.foreign-server:stream_server}")
    private String foreignServer;
    
    @Autowired
    protected StreamManager streamManager;
    
    protected abstract int executeIngest(Stream stream, Connection connection) throws InvalidConnectionStateException, IngestExecutionException;
    
    protected abstract void updateSteamIngestStatus(String streamId, int ingestCount, StreamRuntimeError streamRuntimeError) throws InvalidConfigException;

    protected abstract void postIngestMetrics(String streamId, int ingestedCount);
    /**
     * This method is used to escape embedded double-quotes in object names based on Teradata's convention
     */
    public static String escapeObjectName(String unsafeObjectName) {
        return unsafeObjectName != null ? DOUBLE_QUOTE + unsafeObjectName.replaceAll(DOUBLE_QUOTE, TWO_DOUBLE_QUOTES) + DOUBLE_QUOTE : null;
    }
    
    @Override
    public Integer executeIngestQuery(Stream stream, Connection connection) throws InvalidConfigException {
        String streamId = stream.getId();
        logger.debug("executeIngestQuery() Begin - streamId: {}", streamId);
        long startTime = System.currentTimeMillis();
        boolean success = false;
        int ingestCount = -1;
        StreamRuntimeError streamRuntimeError = null;
        try {
            ingestCount = this.executeIngest(stream, connection);
            success = true;
        } catch (InvalidConnectionStateException invalidConnectionStateException) {
            logger.warn("Ingest task failed - streamId: {}, error: {}", streamId, invalidConnectionStateException);
            streamRuntimeError = StreamRuntimeError.CONNECTION_ERROR;
        } catch (IngestExecutionException ingestExecutionException) {
            logger.warn("Ingest task failed - streamId: {}, error: {}", streamId, ingestExecutionException);
            streamRuntimeError = StreamRuntimeError.INGEST_ERROR;
        } catch (Throwable throwable) {
            logger.warn("Ingest task failed with unchecked exception - streamId: {}, error: {}", streamId, throwable);
            streamRuntimeError = StreamRuntimeError.UNCHECKED_ERROR;
        } finally {
            logger.info("executeIngest completed. streamId: {}, status: {}, ingestCount: {}, durationMs: {}, streamRuntimeError: {}",
                    streamId,
                    success ? "SUCCESS" : "FAILURE",
                    ingestCount,
                    System.currentTimeMillis() - startTime,
                    streamRuntimeError);
        }
        // Update ingest status in stream
        updateSteamIngestStatus(streamId, ingestCount, streamRuntimeError);

        // Post ingest metrics
        postIngestMetrics(streamId, ingestCount);

        return ingestCount;
    }
    
    protected String generateInsertSelectSQL(String databaseName, String tableName, String streamName, List<String> columnNames) {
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
                .append(escapeObjectName(foreignServer));
        logger.debug("Insert Select Query - {}", querySb);
        return querySb.toString();
    }

}
