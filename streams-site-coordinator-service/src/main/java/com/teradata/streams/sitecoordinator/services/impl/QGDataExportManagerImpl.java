package com.teradata.streams.sitecoordinator.services.impl;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import com.teradata.streams.sitecoordinator.ancillary.RecordBatchTunerService;
import com.teradata.streams.sitecoordinator.constants.ErrorMessageTemplates;
import com.teradata.streams.sitecoordinator.dto.stream.ColumnMetadataDTO;
import com.teradata.streams.sitecoordinator.dto.stream.QGTransferRequestDTO;
import com.teradata.streams.sitecoordinator.dto.stream.QGTransferResponseDTO;
import com.teradata.streams.sitecoordinator.dto.stream.QGTransferResponseDTO.STATUS;
import com.teradata.streams.sitecoordinator.dto.worker.IngestTransferTaskStatusDTO;
import com.teradata.streams.sitecoordinator.exceptions.*;
import com.teradata.streams.sitecoordinator.models.IngestWorkerAction;
import com.teradata.streams.sitecoordinator.models.Stream;
import com.teradata.streams.sitecoordinator.models.StreamStatus;
import com.teradata.streams.sitecoordinator.models.Worker;
import com.teradata.streams.sitecoordinator.services.QGDataExportManager;
import com.teradata.streams.sitecoordinator.services.SiteManager;
import com.teradata.streams.sitecoordinator.services.WorkerManager;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Tags;
import io.micrometer.core.instrument.binder.cache.CaffeineCacheMetrics;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

/**
 * Query Grid Manager Service coordinates Query Transfer actions between
 * Ingest workers and SQLE via INSERT SELECT SEQUENCE
 *
 * @author av250051
 */
@Service
public class QGDataExportManagerImpl implements QGDataExportManager {
    Logger logger = LoggerFactory.getLogger(QGDataExportManagerImpl.class);

    private static final Duration LOOP_DURATION = Duration.ofSeconds(5);
    private static final Duration WRITE_TIMEOUT_DURATION = Duration.ofSeconds(25);
    private static final long DEFAULT_SLEEP_FETCH_RESULT_MS = 10;

    private Cache<String, QGTransferSession> qgTransferSessionByQueryIdCache;
    
    private final WorkerManager workerManager;
    
    private final SiteManager siteManager;

    private final RecordBatchTunerService recordBatchTunerService;

    @Value("${query-grid.transferTimeoutMs:45000}")
    private long executeTransferTimeoutMs;
    
    private final MeterRegistry meterRegistry;
    
    public QGDataExportManagerImpl(MeterRegistry meterRegistry, WorkerManager workerManager, SiteManager siteManager,
                                   RecordBatchTunerService recordBatchTunerService) {
        this.meterRegistry = meterRegistry;
        this.workerManager = workerManager;
        this.siteManager = siteManager;
        this.recordBatchTunerService = recordBatchTunerService;
        init();
    }

    static class QGTransferSession {
        String queryId;
        QGTransferRequestDTO qgTransferRequestDTO;
        Long transferBeginTime;
        Map<String, IngestTransferTaskStatusDTO> ingestTransferTaskStatusDTOByWorkerIdMap;

        public QGTransferSession(String queryId,QGTransferRequestDTO qgTransferRequestDTO, Long transferBeginTime) {
            this.queryId = queryId;
            this.qgTransferRequestDTO = qgTransferRequestDTO;
            this.transferBeginTime = transferBeginTime;
            this.ingestTransferTaskStatusDTOByWorkerIdMap = new HashMap<>();
        }

        @Override
        public String toString() {
            return "QGTransferSession{" +
                    "\n\t queryId='" + queryId + '\'' +
                    ",\n\t qgTransferRequestDTO=" + qgTransferRequestDTO +
                    ",\n\t transferBeginTime=" + transferBeginTime +
                    ",\n\t elapsedMillis=" + (System.currentTimeMillis() - transferBeginTime )+
                    ",\n\t ingestTransferTaskStatusDTOByWorkerIdMap=" + ingestTransferTaskStatusDTOByWorkerIdMap +
                    '}';
        }
    }

    private void init() {
        qgTransferSessionByQueryIdCache = Caffeine.newBuilder()
                .maximumSize(10_000)
                .expireAfterAccess(5, TimeUnit.MINUTES)
                .recordStats()
                .build();
        new CaffeineCacheMetrics(qgTransferSessionByQueryIdCache, "qg.transfer.session.cache", Tags.empty())
                .bindTo(meterRegistry);
    }

    private void checkIfStreamStateValid(String streamId) throws InvalidConfigException, InvalidStreamStateException {
        if (siteManager.getStream(streamId) == null) {
            logger.error("Invalid Stream Id, streamId: {}", streamId);
            throw new InvalidConfigException(ErrorMessageTemplates.UNKNOWN_ERROR_MESSAGE);
        }
        if (siteManager.getStream(streamId).getStreamStatus().getCurrentState().get() == StreamStatus.STATE.STOPPED) {
            logger.error("Invalid Stream state, streamId: {},state: {}, reason: {}",
                    streamId,
                    siteManager.getStream(streamId).getStreamStatus().getCurrentState().get(),
                    siteManager.getStream(streamId).getStreamStatus().getReason());
            throw new InvalidStreamStateException("Invalid stream Id");
        }
    }

    private void updateStream(IngestTransferTaskStatusDTO ingestTransferTaskStatusDTO, String workerId, 
                              QGTransferSession transferSession) 
            throws InvalidConfigException {
        String streamId = ingestTransferTaskStatusDTO.getStreamId();
        logger.debug("updateStream() begin - streamId: {}",streamId);
        Stream stream = siteManager.getStream(streamId);
        StreamStatus streamStatus = stream.getStreamStatus();
        ingestTransferTaskStatusDTO
                .getTransferredOffsets()
                .entrySet()
                .stream()
                .forEach(entry-> streamStatus.updateOffset(entry.getKey(), entry.getValue()));

        boolean isErrorExport = transferSession.qgTransferRequestDTO.isErrorRecords();
        streamStatus.updateStats(workerId, ingestTransferTaskStatusDTO, isErrorExport);
        
        logger.debug("updateStream() stream offsets now - streamId: {}, offsets: {}. Oldest timestamp = {}, " 
                        +  "Average timestamp = {}", streamId, streamStatus.getCurrentIngestedOffsets(), 
                ingestTransferTaskStatusDTO.getOldestTimestampMs(), ingestTransferTaskStatusDTO.getAverageTimestampMs());
    }

    @Override
    public void accumulateTransferResult(String workerId, IngestTransferTaskStatusDTO ingestTransferTaskStatusDTO)
            throws IngestExecutionException, InvalidStreamStateException, InvalidConfigException {
        String queryId = ingestTransferTaskStatusDTO.getQueryId();
        String streamId = ingestTransferTaskStatusDTO.getStreamId();
        // Validate streamId
        checkIfStreamStateValid(streamId);

        QGTransferSession transferSession = qgTransferSessionByQueryIdCache.getIfPresent(queryId);
        if (transferSession == null) {
            logger.error("QG Transfer session not found for streamId: {}, queryId: {}, workerId: {}", streamId, queryId, workerId);
            throw new IngestExecutionException("QG Transfer session not found  for queryId: " + queryId);
        }
        // Get Worker Response Map
        final Map<String, IngestTransferTaskStatusDTO> workerResponses =
                transferSession.ingestTransferTaskStatusDTOByWorkerIdMap;
        workerResponses.put(workerId, ingestTransferTaskStatusDTO);
        // Update stream status with latest offset for this worker
        updateStream(ingestTransferTaskStatusDTO, workerId, transferSession);

        logger.debug("QG Transfer session updated with response from worker, streamId: {}, queryId: {}, workerId: {}", streamId, queryId, workerId);
    }

    @Override
    public QGTransferResponseDTO executeTransferAndGetStatus(QGTransferRequestDTO transferRequestDTO)
            throws InvalidStreamStateException, InvalidConfigException {
        String queryId = transferRequestDTO.getQueryId();
        String streamId = transferRequestDTO.getStreamId();
        // Validate streamId
        checkIfStreamStateValid(streamId);
        logger.info("executeTransferAndGetStatus()  begin - streamId: {}, queryId: {}", streamId, queryId);
        QGTransferSession transferSession = qgTransferSessionByQueryIdCache.getIfPresent(queryId);
        QGTransferResponseDTO qgTransferResponseDTO = null;

        if (transferSession == null) {
            try {
                qgTransferResponseDTO = this.registerNewTransferRequest(transferRequestDTO);
            } catch (InvalidStreamStateException e) {
                logger.error("Failed executeTransferAndGetStatus() - streamId: {}, queryId: {}, error: {}", streamId, queryId, e);
                qgTransferResponseDTO = new QGTransferResponseDTO();
                qgTransferResponseDTO.setStatus(STATUS.FAILED);
                qgTransferResponseDTO.setError("failed to execute Transfer - " + e.getLocalizedMessage());
            }
        } else {
                qgTransferResponseDTO = this.fetchTransferResults(transferRequestDTO);
        }
        logger.debug("executeTransferAndGetStatus() return - streamId: {}, queryId: {},qgTransferResponse: {}", streamId, queryId, qgTransferResponseDTO);
        return qgTransferResponseDTO;
    }

    QGTransferResponseDTO registerNewTransferRequest(QGTransferRequestDTO transferRequestDTO) throws InvalidStreamStateException, InvalidConfigException {
        String queryId = transferRequestDTO.getQueryId();
        logger.debug("Begin registerNewTransferRequest() - queryId {}", queryId);
        String streamId = transferRequestDTO.getStreamId();
        int maxBatches = recordBatchTunerService.getSuggestedBatchesPerWorker(streamId);
        logger.debug("Suggested batches per worker:" + maxBatches);
        // Fetch Active worker list for stream from WorkerManager
        List<Worker> workerList = workerManager.getActiveWorkers(streamId);
        // Send a transfer request to workers

        boolean workSubmittedToAllWorkers = workerList.stream().allMatch(worker -> {
            try {
                workerManager.submitAction(IngestWorkerAction.from(transferRequestDTO, worker.getId(), maxBatches));
                return true;
            } catch (CapacityException | InvalidStreamStateException | InvalidWorkerStateException | InvalidConfigException e) {
                logger.warn("Failed to submit new ingest task to worker, workerId: {}, streamId: {}", worker.getId(), streamId);
            }
            return false;
        });
        if (!workSubmittedToAllWorkers) {
            logger.warn("Ingest work could not be submitted to all active workers. Aborting ");
            return new QGTransferResponseDTO() {{
                this.setStatus(STATUS.FAILED);
                this.setError("worker(s) inactive");
            }};
        }

        Long transferBeginTime = System.currentTimeMillis();
        // Save a transfer state in inMemory store with an expiry of 5 minutes
        QGTransferSession transferSession = new QGTransferSession(queryId,transferRequestDTO, transferBeginTime);
        // Build the Map of workers and Expected responses
        workerList.forEach(worker -> {
            transferSession.ingestTransferTaskStatusDTOByWorkerIdMap.put(worker.getId(), null);
        });        // Save state for future ref
        qgTransferSessionByQueryIdCache.put(queryId, transferSession);
        return new QGTransferResponseDTO() {{
            this.setStatus(STATUS.IN_PROGRESS);
        }};
    }

    private boolean checkIfAnyWorkerFailedToTransfer(Map<String, IngestTransferTaskStatusDTO> workerResponses) {
        // Loop through all worker responses
        for (String workerId : workerResponses.keySet()) {
            if (workerResponses.get(workerId) != null) {
                IngestTransferTaskStatusDTO ingestTransferTaskStatusDTO = workerResponses.get(workerId);
                if (ingestTransferTaskStatusDTO.getTransferStatus() == IngestTransferTaskStatusDTO.Status.FAILURE) {
                    logger.info("checkIfAnyResponsesFailed() failure response for workerId: {}", workerId);
                    return true;
                }
            }
        }
        return false;
    }

    private boolean checkIfAllResponsesReceived(Map<String, IngestTransferTaskStatusDTO> workerResponses) {
        // Loop through all worker responses
        for (String workerId : workerResponses.keySet()) {
            if (workerResponses.get(workerId) == null) {
                return false;
            }
        }
        return true;
    }

    private void logTransferSessionState(QGTransferSession transferSession) {
        logger.info("Session State details - qgTransferSession: {}", transferSession);
    }

    private void clearTransferSessionState(String queryId){
        logger.debug("Cleaning Up inMemory state for queryId: {}", queryId);
        qgTransferSessionByQueryIdCache.invalidate(queryId);
    }

    QGTransferResponseDTO fetchTransferResults(QGTransferRequestDTO transferRequestDTO) throws InvalidConfigException {
        String queryId = transferRequestDTO.getQueryId();
        logger.debug("fetchTransferResults() begin - queryId {}", queryId);
        // Get inMemory state
        QGTransferSession transferSession = qgTransferSessionByQueryIdCache.getIfPresent(queryId);
        final Map<String, IngestTransferTaskStatusDTO> workerResponses =
                transferSession.ingestTransferTaskStatusDTOByWorkerIdMap;
        // Wait for Worker Responses in a loop
        // Quit the loop if any of following
        //  - all worker responses have been received and all look good
        //  - any of the worker responses indicates failure
        //  - loop DURATION timeout
        boolean allResponsesReceived = false;
        boolean anyWorkerFailedToIngest = false;
        final long loopBeginTime = System.currentTimeMillis();
        while (true) {
            // break if loop duration time out
            if (System.currentTimeMillis() - loopBeginTime > LOOP_DURATION.toMillis()) break;
            anyWorkerFailedToIngest = checkIfAnyWorkerFailedToTransfer(workerResponses);
            // break if any failures detected
            if(anyWorkerFailedToIngest) break;
            allResponsesReceived = checkIfAllResponsesReceived(workerResponses);
            // break if all responses received
            if(allResponsesReceived) break;
            // Sleep for a 10 ms
            try {
                TimeUnit.MILLISECONDS.sleep(DEFAULT_SLEEP_FETCH_RESULT_MS);
            } catch (InterruptedException e) {
                logger.warn("fetchTransferResults : loop Interrupted exception", e);
                break;
            }
        }
        logger.debug("fetchTransferResults() wait done - queryId {}, " +
                        "allResponsesReceived: {}, anyWorkerFailedToIngest: {} ",
                queryId, allResponsesReceived,anyWorkerFailedToIngest);

        // Responses
        QGTransferResponseDTO qgTransferResponseDTO = new QGTransferResponseDTO();
        // Explicit - Failure
        if (anyWorkerFailedToIngest) {
            // Log session state
            logTransferSessionState(transferSession);

            qgTransferResponseDTO.setStatus(QGTransferResponseDTO.STATUS.FAILED);
            // Which workers failed and why ?
            List<String>
                    transferErrorsList =
                    workerResponses
                            .entrySet()
                            .stream()
                            .filter(e -> e.getValue() != null
                                    && e.getValue().getTransferStatus()
                                    == IngestTransferTaskStatusDTO.Status.FAILURE)
                            .map(e -> String.format("workerId: %s, reason: %s", e.getKey(), e.getValue().getTransferError()))
                            .collect(Collectors.toList());
            qgTransferResponseDTO.setError(String.join(", ", transferErrorsList));
            logger.info("fetchTransferResults() failure - queryId {},transferErrorsList", queryId, transferErrorsList);
            clearTransferSessionState(queryId);
            return qgTransferResponseDTO;
        }
        // Success
        if (allResponsesReceived) {
            // All workers successful when none failed and none waiting for reply
            //  - reply with success
            qgTransferResponseDTO.setStatus(QGTransferResponseDTO.STATUS.SUCCESS);
            int sumOfWorkerIngests = workerResponses
                    .values()
                    .stream()
                    .map(IngestTransferTaskStatusDTO::getTransferredCount)
                    .reduce(0, Integer::sum);
            qgTransferResponseDTO.setInsertCount(sumOfWorkerIngests);
            int totalExportedBatches = workerResponses
                    .values()
                    .stream()
                    .mapToInt(transferStatus -> transferStatus.getExportedRecordBatches())
                    .sum();
            siteManager
                    .getStream(transferRequestDTO.getStreamId())
                    .getStreamStatus()
                    .setLastIngestRecordBatches(totalExportedBatches);
            logger.debug("fetchTransferResults() OK - queryId {}, batches ingested {}", queryId, totalExportedBatches);
            clearTransferSessionState(queryId);
            return qgTransferResponseDTO;
        }
        

        // Timeout - Failure
        if ((System.currentTimeMillis() - transferSession.transferBeginTime)
                > executeTransferTimeoutMs) {
            // Log session state
            logTransferSessionState(transferSession);
            qgTransferResponseDTO.setStatus(QGTransferResponseDTO.STATUS.FAILED);
            // Which workers timed out and which did not ?
            List<String>
                    transferErrorsList =
                    workerResponses
                            .entrySet()
                            .stream()
                            .map(e -> String.format("workerId: %s, isTimeout: %s", e.getKey(),
                                    e.getValue() == null))
                            .collect(Collectors.toList());
            qgTransferResponseDTO.setError(String.join(", ", transferErrorsList));
            logger.warn("fetchTransferResults() Timed out - queryId {},transferErrorsList: {}", queryId,transferErrorsList);
            clearTransferSessionState(queryId);
            return qgTransferResponseDTO;
        }
        // Reply with in progress
        qgTransferResponseDTO.setStatus(QGTransferResponseDTO.STATUS.IN_PROGRESS);
        return qgTransferResponseDTO;
    }

    @Override
    public List<ColumnMetadataDTO> getColumnMetadata(String streamId, boolean errorStream) throws InvalidConfigException {
        Stream stream = siteManager.getStream(streamId);
        if (stream == null) {
            logger.warn("FATAL getColumnMetadata() Stream not found, streamId: {}", streamId);
            return null;
        } else if (stream.getStreamStatus().getCurrentState().get() == StreamStatus.STATE.ACTIVE) {
            List<ColumnMetadataDTO> metadata = (errorStream ? stream
                    .getRecordErrorHandlingConfig()
                    .getTransformationRules() : stream
                    .getShreddingConfig()
                    .getTransformationRules())
                    .stream()
                    .map(ColumnMetadataDTO::from)
                    .collect(Collectors.toList());
            logger.debug("OK getColumnMetadata() streamState: {}, streamId: {},metadata: {}",
                    stream.getStreamStatus().getCurrentState().get(), streamId, metadata);
            return metadata;
        } else {
            logger.warn("FAIL getColumnMetadata() streamState: {}, streamId: {}",
                    stream.getStreamStatus().getCurrentState().get(), streamId);
            return null;
        }
    }

}
