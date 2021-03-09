package com.teradata.streams.sitecoordinator.services.impl;

import com.github.benmanes.caffeine.cache.Caffeine;
import com.github.benmanes.caffeine.cache.LoadingCache;
import com.teradata.streams.sitecoordinator.dto.stream.ColumnMetadataDTO;
import com.teradata.streams.sitecoordinator.dto.stream.QGTransferRequestDTO;
import com.teradata.streams.sitecoordinator.dto.stream.QGTransferResponseDTO;
import com.teradata.streams.sitecoordinator.dto.worker.IngestTransferTaskStatusDTO;
import com.teradata.streams.sitecoordinator.exceptions.*;
import com.teradata.streams.sitecoordinator.models.IngestWorkerTransferAction;
import com.teradata.streams.sitecoordinator.models.Stream;
import com.teradata.streams.sitecoordinator.models.StreamStatus;
import com.teradata.streams.sitecoordinator.models.Worker;
import com.teradata.streams.sitecoordinator.services.QGDataExportManager;
import com.teradata.streams.sitecoordinator.services.SiteManager;
import com.teradata.streams.sitecoordinator.services.WorkerManager;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import javax.annotation.PostConstruct;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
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

    private final Duration LOOP_DURATION = Duration.ofSeconds(5);
    private final Duration WRITE_TIMEOUT_DURATION = Duration.ofSeconds(25);

    LoadingCache<String, QGTransferSession> qgTransferSessionByQueryIdCache;

    @Autowired
    private WorkerManager workerManager;

    @Autowired
    private SiteManager siteManager;

    @Value("${query-grid.transferTimeoutMs:15000}")
    private long executeTransferTimeoutMs;

    static class QGTransferSession {
        QGTransferRequestDTO qgTransferRequestDTO;
        Long transferBeginTime;
        Map<String, IngestTransferTaskStatusDTO> ingestTransferTaskStatusDTOByWorkerIdMap;

        public QGTransferSession(QGTransferRequestDTO qgTransferRequestDTO, Long transferBeginTime) {
            this.qgTransferRequestDTO = qgTransferRequestDTO;
            this.transferBeginTime = transferBeginTime;
            this.ingestTransferTaskStatusDTOByWorkerIdMap = new ConcurrentHashMap<>();
        }
    }

    @PostConstruct
    private void init() {
        qgTransferSessionByQueryIdCache = Caffeine.newBuilder()
                .maximumSize(10_000)
                .expireAfterWrite(5, TimeUnit.MINUTES)
                .refreshAfterWrite(1, TimeUnit.MINUTES)
                .build(k -> new QGTransferSession(null, null));
    }

    private void checkIfStreamStateValid(String streamId) throws InvalidConfigException,InvalidStreamStateException{
        if(siteManager.getStream(streamId) == null){
            logger.info("Invalid Stream Id, streamId: {}",streamId);
            throw new InvalidConfigException("Invalid stream Id");
        }
        if(siteManager.getStream(streamId).getStreamStatus().getCurrentState() == StreamStatus.STATE.STOPPED){
            logger.info("Invalid Stream state, streamId: {},state: {}, reason: {}",
                    streamId,
                    siteManager.getStream(streamId).getStreamStatus().getCurrentState(),
                    siteManager.getStream(streamId).getStreamStatus().getReason());
            throw new InvalidStreamStateException("Invalid stream Id");
        }
    }
    @Override
    public void accumulateTransferResult(String workerId, IngestTransferTaskStatusDTO ingestTransferTaskStatusDTO)
            throws IngestExecutionException, InvalidStreamStateException, InvalidConfigException {
        String queryId = ingestTransferTaskStatusDTO.getQueryId();
        String streamId = ingestTransferTaskStatusDTO.getStreamId();
        // Validate streamId
        checkIfStreamStateValid(streamId);

        QGTransferSession transferSession = qgTransferSessionByQueryIdCache.get(queryId);
        if (transferSession == null) {
            logger.warn("QG Transfer session not found  for queryId: {}, workerId: {}", queryId, workerId);
            throw new IngestExecutionException("QG Transfer session not found  for queryId: " + queryId);
        }
        // Get Worker Response Map
        final Map<String, IngestTransferTaskStatusDTO> workerResponses =
                transferSession.ingestTransferTaskStatusDTOByWorkerIdMap;
        workerResponses.put(workerId, ingestTransferTaskStatusDTO);
        logger.debug("QG Transfer session updated with response for worker queryId: {}, workerId: {}", queryId, workerId);
    }

    @Override
    public QGTransferResponseDTO executeTransferAndGetStatus(QGTransferRequestDTO transferRequestDTO)
            throws InvalidStreamStateException, InvalidConfigException {
        String queryId = transferRequestDTO.getQueryId();
        String streamId = transferRequestDTO.getStreamId();
        // Validate streamId
        checkIfStreamStateValid(streamId);
        logger.info("Begin executeTransferAndGetStatus() - queryId: {},streamId: {}", queryId,streamId);
        QGTransferSession transferSession = qgTransferSessionByQueryIdCache.get(queryId);
        if (transferSession == null) {
            try {
                return this.registerNewTransferRequest(transferRequestDTO);
            } catch (InvalidStreamStateException e) {
                logger.warn("Failed executeTransferAndGetStatus() - queryId: {}",queryId,e);
                return new QGTransferResponseDTO() {{
                    this.setStatus(STATUS.FAILED);
                    this.setError("FAILURE - "+e.getLocalizedMessage());
                }};
            }
        } else {
            return this.fetchTransferResults(transferRequestDTO);
        }
    }

    QGTransferResponseDTO registerNewTransferRequest(QGTransferRequestDTO transferRequestDTO) throws InvalidStreamStateException, InvalidConfigException {
        String queryId = transferRequestDTO.getQueryId();
        logger.info("Begin registerNewTransferRequest() - queryId {}", queryId);
        String streamId = transferRequestDTO.getStreamId();
        // Fetch Active worker list for stream from WorkerManager
        List<Worker> workerIdList = workerManager.getActiveWorkers(streamId);
        // Send a transfer request to workers

        boolean workSubmittedToAllWorkers = workerIdList.stream().allMatch(workerId -> {
            try {
                workerManager.submitAction(IngestWorkerTransferAction.from(transferRequestDTO));
                return true;
            } catch (CapacityException | InvalidStreamStateException | InvalidWorkerStateException | InvalidConfigException e) {
                logger.warn("Failed to submit new ingest task to worker, workerId: {}, streamId: {}", workerId, streamId);
            }
            return false;
        });
        if(!workSubmittedToAllWorkers){
            logger.warn("Ingest work could not be submitted to all active workers. Aborting ");
            return new QGTransferResponseDTO() {{
                this.setStatus(STATUS.FAILED);
                this.setError("worker(s) inactive");
            }};
        }
        // Map containing individual worker responses for the transfer request
        Map<String, IngestTransferTaskStatusDTO> workerResponses
                = new HashMap<>(workerIdList.stream().collect(Collectors.toMap(Worker::getId, null)));
        Long beginTime = System.currentTimeMillis();
        // Save a transfer state in inMemory store with an expiry of 5 minutes
        QGTransferSession transferSession = new QGTransferSession(transferRequestDTO, beginTime);
        // Save state for future ref
        qgTransferSessionByQueryIdCache.put(queryId, transferSession);
        return new QGTransferResponseDTO() {{
            this.setStatus(STATUS.IN_PROGRESS);
        }};
    }

    QGTransferResponseDTO fetchTransferResults(QGTransferRequestDTO transferRequestDTO) {
        String queryId = transferRequestDTO.getQueryId();
        String streamId = transferRequestDTO.getStreamId();
        logger.info("Begin fetchTransferResults() - queryId {}", queryId);
        // Get inMemory state
        QGTransferSession transferSession = qgTransferSessionByQueryIdCache.get(queryId);
        // Get Worker Response Map
        final Map<String, IngestTransferTaskStatusDTO> workerResponses =
                transferSession.ingestTransferTaskStatusDTOByWorkerIdMap;
        final long beginTime = System.currentTimeMillis();
        boolean allResponsesReceived = false;
        // Should clean up after completion
        while (System.currentTimeMillis() - beginTime < LOOP_DURATION.toMillis()) {
            // Check if all workers Replied
            allResponsesReceived = workerResponses
                    .entrySet()
                    .stream().noneMatch(e -> e.getValue() == null);
            if (allResponsesReceived) break;
            try {
                TimeUnit.MILLISECONDS.sleep(100);
            } catch (InterruptedException e) {
                logger.warn("Interrupted exception", e);
                break;
            }
        }
        boolean isTimeOut = System.currentTimeMillis() - transferSession.transferBeginTime > WRITE_TIMEOUT_DURATION.toMillis();
        QGTransferResponseDTO qgTransferResponseDTO = new QGTransferResponseDTO();
        logger.debug("Transfer workerResponses: {}", workerResponses);
        if (allResponsesReceived) {
            boolean isSuccess = workerResponses
                    .values()
                    .stream()
                    .map(ingestTransferTaskStatusDTO ->
                            ingestTransferTaskStatusDTO.getTransferStatus()
                                    == IngestTransferTaskStatusDTO.Status.SUCCESS)
                    .reduce(true, (allOk, isThisOk) -> allOk && isThisOk);
            logger.info("Worker Transfer status {}", isSuccess ? "OK" : "NOT OK");
            if (isSuccess) {
                long ingestCount = workerResponses
                        .values()
                        .stream()
                        .map(IngestTransferTaskStatusDTO::getTransferredCount)
                        .reduce(0L, Long::sum);
                logger.info("Total transfer count {}", ingestCount);
                qgTransferResponseDTO.setInsertCount(ingestCount);
                qgTransferResponseDTO.setStatus(QGTransferResponseDTO.STATUS.SUCCESS);
            } else {
                qgTransferResponseDTO.setStatus(QGTransferResponseDTO.STATUS.FAILED);
                qgTransferResponseDTO.setError("transfer failure in one or more workers");
            }
        } else if (isTimeOut) {
            logger.warn("Transfer request timeout for queryId: {}", queryId);
            qgTransferResponseDTO.setStatus(QGTransferResponseDTO.STATUS.FAILED);
            qgTransferResponseDTO.setError("Transfer timeout");
        } else {
            logger.warn("Transfer request inprogress for queryId: {}", queryId);
            qgTransferResponseDTO.setStatus(QGTransferResponseDTO.STATUS.IN_PROGRESS);
        }
        if (allResponsesReceived || isTimeOut) {
            logger.debug("Cleaning Up inMemory state for queryId: {}", queryId);
            qgTransferSessionByQueryIdCache.invalidate(queryId);
        }
        return qgTransferResponseDTO;
    }

    @Override
    public List<ColumnMetadataDTO> getColumnMetadata(String streamId) throws InvalidConfigException {
        Stream stream = siteManager.getStream(streamId);
        if (stream == null) {
            logger.warn("FATAL getColumnMetadata() Stream not found streamId {}", streamId);
            return null;
        } else if (stream.getStreamStatus().getCurrentState() == StreamStatus.STATE.ACTIVE) {
            List<ColumnMetadataDTO> metadata = stream
                    .getShreddingConfig()
                    .getTransformationRules()
                    .stream()
                    .map(ColumnMetadataDTO::from)
                    .collect(Collectors.toList());
            logger.debug("OK   getColumnMetadata() streamState {},streamId {},metadata {}",
                    stream.getStreamStatus().getCurrentState(), streamId, metadata);
            return metadata;
        } else {
            logger.debug("FAIL getColumnMetadata() streamState {},streamId {}",
                    stream.getStreamStatus().getCurrentState(), streamId);
            return null;
        }
    }

}
