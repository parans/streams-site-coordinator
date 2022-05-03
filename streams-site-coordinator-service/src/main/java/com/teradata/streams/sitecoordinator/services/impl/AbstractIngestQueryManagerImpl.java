package com.teradata.streams.sitecoordinator.services.impl;

import java.sql.Connection;
import java.util.*;

import com.teradata.streams.sitecoordinator.exceptions.*;
import com.teradata.streams.sitecoordinator.models.IngestQueryStatus;
import com.teradata.streams.sitecoordinator.services.autoscaler.EventStore;
import io.micrometer.core.instrument.DistributionSummary;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Tag;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;

import com.teradata.streams.sitecoordinator.models.Stream;
import com.teradata.streams.sitecoordinator.services.DataIngestQueryManager;
import com.teradata.streams.sitecoordinator.services.StreamManager;

import javax.annotation.PostConstruct;

public abstract class AbstractIngestQueryManagerImpl implements DataIngestQueryManager {
    
    private static final Logger logger = LoggerFactory.getLogger(AbstractIngestQueryManagerImpl.class);
    
    private static final String DOUBLE_QUOTE = "\"";
    private static final String TWO_DOUBLE_QUOTES = "\"\"";

    protected final MeterRegistry meterRegistry;

    @Value("${site-coordinator.stream.db.foreign-server:stream_server}")
    private String foreignServer;
    
    @Autowired
    protected StreamManager streamManager;

    @Value("#{${site-coordinator.stream.db.retryableErrorCodes}}")
    protected List<Integer> retryableErrorCodes;

    @Value("#{${site-coordinator.stream.db.nonRetryableErrorCodes}}")
    protected List<Integer> nonRetryableErrorCodes;

    protected Map<Integer, StreamRuntimeError> errorClassification;


    protected AbstractIngestQueryManagerImpl(MeterRegistry meterRegistry) {
        this.meterRegistry = meterRegistry;
        errorClassification = new HashMap<>();
    }

    @PostConstruct
    protected void init() {
        retryableErrorCodes.forEach(errorCode -> {
            errorClassification.put(errorCode, StreamRuntimeError.RETRYABLE_INGEST_ERROR);
        });

        nonRetryableErrorCodes.forEach(errorCode -> {
            if (errorCode.intValue() == SQLEErrorCodes.ERROR_CODE_2644.getValue()) {
                errorClassification.put(errorCode, StreamRuntimeError.INGEST_DISK_FULL_ERROR);
            } else {
                errorClassification.put(errorCode, StreamRuntimeError.INGEST_ERROR);
            }
        });
    }
    
    protected abstract int executeIngest(Stream stream, Connection connection) throws InvalidConnectionStateException, IngestExecutionException;
    
    protected abstract void updateStreamIngestStatus(Stream stream, int ingestCount, StreamRuntimeError streamRuntimeError) throws InvalidConfigException;

    protected abstract void postIngestMetrics(Stream stream, int ingestedCount);
    /**
     * This method is used to escape embedded double-quotes in object names based on Teradata's convention
     */
    public static String escapeObjectName(String unsafeObjectName) {
        return unsafeObjectName != null ? DOUBLE_QUOTE + unsafeObjectName.replaceAll(DOUBLE_QUOTE, TWO_DOUBLE_QUOTES) + DOUBLE_QUOTE : null;
    }

    private void logIngestErrorMetric(Stream stream, int sqlErrorCode) {
        if(!errorClassification.containsKey(sqlErrorCode)) {
            List<Tag> tags = List.of(Tag.of("stream.id", stream.getId()));
            DistributionSummary summary = meterRegistry.summary("insert.select.unknown.error.code", tags);
            summary.record(sqlErrorCode);
        }
    }

    @Override
    public IngestQueryStatus executeIngestQuery(Stream stream, Connection connection) throws InvalidConfigException {
        String streamId = stream.getId();
        logger.debug("executeIngestQuery() Begin - streamId: {}", streamId);
        long startTime = System.currentTimeMillis();
        boolean success = false;
        int ingestCount = -1;
        StreamRuntimeError streamRuntimeError = null;
        String errorString = "";

        try {
            ingestCount = this.executeIngest(stream, connection);
            success = true;
        } catch (InvalidConnectionStateException invalidConnectionStateException) {
            logger.warn("Ingest task failed - streamId: {}, error: {}", streamId, invalidConnectionStateException);
            streamRuntimeError = StreamRuntimeError.CONNECTION_ERROR;
        } catch (IngestExecutionException ingestExecutionException) {
            logger.warn("Ingest task failed - streamId: {}, error: {}", streamId, ingestExecutionException);
            int sqlErrorCode = ingestExecutionException.getSqlErrorCode();
            errorString = ingestExecutionException.getMessage();
            streamRuntimeError = errorClassification.containsKey(sqlErrorCode)
                    ? errorClassification.get(sqlErrorCode)
                    : StreamRuntimeError.INGEST_ERROR;
            
            logIngestErrorMetric(stream, sqlErrorCode);

        } catch (Throwable throwable) {
            logger.warn("Ingest task failed with unchecked exception - streamId: {}, error: {}", streamId, throwable);
            errorString = throwable.getMessage();
            streamRuntimeError = StreamRuntimeError.UNCHECKED_ERROR;
        } finally {
            logger.info("executeIngest completed. streamId: {}, status: {}, ingestCount: {}, durationMs: {}, streamRuntimeError: {}",
                    streamId,
                    success ? "SUCCESS" : "FAILURE",
                    ingestCount,
                    System.currentTimeMillis() - startTime,
                    streamRuntimeError);
        }

        if (success) {
            EventStore.onStreamPerfData(    // Alex: this needs to be called before updateStreamIngestStatus (which resets BytesExported counter)
                    streamId,   // what stream
                    startTime,  // when ingest started
                    System.currentTimeMillis(), // when ingest finished
                    stream.getStreamStatus().getBytesExported(),    // how many bytes were ingested
                    (long) ingestCount);    // how many records were ingested (affected)
        }

        // Update ingest status in stream
        updateStreamIngestStatus(stream, ingestCount, streamRuntimeError);

        // Post ingest metrics
        postIngestMetrics(stream, ingestCount);

        return new IngestQueryStatus(ingestCount, streamRuntimeError, errorString);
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
