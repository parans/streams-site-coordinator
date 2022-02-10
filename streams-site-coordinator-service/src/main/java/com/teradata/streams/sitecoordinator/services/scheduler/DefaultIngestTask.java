package com.teradata.streams.sitecoordinator.services.scheduler;

import java.math.BigInteger;
import java.sql.Connection;
import java.util.HashMap;
import java.util.LinkedList;
import java.util.List;
import java.util.Map;
import java.util.function.Consumer;

import com.teradata.streams.sitecoordinator.ancillary.RecordBatchTunerService;
import com.teradata.streams.sitecoordinator.ancillary.RecordBatchTunerServiceImpl;
import com.teradata.streams.sitecoordinator.dto.stream.StartStreamRequestDTO;
import com.teradata.streams.sitecoordinator.exceptions.CoordinatorManagerException;
import com.teradata.streams.sitecoordinator.exceptions.StreamRuntimeError;
import com.teradata.streams.sitecoordinator.models.IngestQueryStatus;
import com.teradata.streams.sitecoordinator.services.CoordinatorManagerService;
import com.teradata.streams.sitecoordinator.services.StreamManager;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.teradata.streams.sitecoordinator.util.BeanUtil;
import com.teradata.streams.sitecoordinator.exceptions.InvalidStateException;
import com.teradata.streams.sitecoordinator.models.Stream;
import com.teradata.streams.sitecoordinator.services.DataIngestQueryManager;

/**
 * Implementation of IngestTask. This implementation is a period based
 * IngestTask
 *
 * @author sp186129
 *
 */
public class DefaultIngestTask extends AbstractIngestTask {
    private static Logger logger = LoggerFactory.getLogger(DefaultIngestTask.class);

    private static long DEFAULT_INGEST_INTERVAL_MS = 500L;
    private long periodInMs;
    private long deadline;
    private CoordinatorManagerService coordinatorManagerService;
    private StreamManager streamManager;
    private RecordBatchTunerService recordBatchTunerService;

    private void init(long periodInMs, StreamManager streamManager, CoordinatorManagerService coordinatorManagerService,
                      RecordBatchTunerService recordBatchTunerService) {
        this.periodInMs = periodInMs;
        this.deadline = periodInMs + System.currentTimeMillis();
        this.coordinatorManagerService = coordinatorManagerService;
        this.streamManager = streamManager;
        this.recordBatchTunerService = recordBatchTunerService;
    }

    public DefaultIngestTask(Stream stream, StreamManager streamManager, CoordinatorManagerService coordinatorManagerService,
                             RecordBatchTunerService recordBatchTunerService) {
        super(stream);
        init(DEFAULT_INGEST_INTERVAL_MS, streamManager, coordinatorManagerService, recordBatchTunerService);
    }

    public DefaultIngestTask(Stream stream, long periodInMs, StreamManager streamManager, CoordinatorManagerService coordinatorManagerService,
                             RecordBatchTunerService recordBatchTunerService) {
        super(stream);
        if (periodInMs < 0)
            throw new IllegalArgumentException("Invalid scheduling interval");
        init(periodInMs, streamManager, coordinatorManagerService, recordBatchTunerService);
    }

    @Override
    public long schedulingCriteria() {
        return deadline;
    }

    @Override
    public void adjustSchedulingCriteria() {
        this.deadline = System.currentTimeMillis() + periodInMs;
    }

    @Override
    public boolean isRunnable() {
        return this.getIngestTaskStatus() == IngestTask.IngestTaskStatus.READY;
    }

    @Override
    public void processPendingReadySignals(Consumer<IngestTask> consumer) {
        if (readySignalCount() == 0) {
            return;
        }
        // reset the ready signal counter
        this.resetReadySignalCount();

        boolean updated = false;
        try {
            // When another thread has set it to terminate then an exception is thrown
            // updated will be false if some other thread has set it to READY
            updated = this.setTaskStatus(IngestTaskStatus.READY);
        } catch (InvalidStateException e) {
            logger.warn("Cannot set task status for stream {}:", this.getStream().getId() , e);
            return;
        }
        if (updated) {
            consumer.accept(this);
            logger.debug("Task added to queue:{}, {}", this.getStream().getId(), getIngestTaskStatus());
        }
    }

    protected List<DataIngestQueryManager> queryManagers(Stream stream) {
        List<DataIngestQueryManager> qmList = new LinkedList<>();
        if (stream.getStreamStatus().isDataRecordsAvailableToIngest()) {
            qmList.add(BeanUtil.getBean("dataIngestQueryManager", DataIngestQueryManager.class));
        }
        if (stream.getStreamStatus().isErrorRecordsAvailableToIngest()) {
            qmList.add(BeanUtil.getBean("errorIngestQueryManager", DataIngestQueryManager.class));
        }
        return qmList;
    }

    Map<String, String> reconcileOffsets(List<Map<String, String>> offsetList) {
        if (offsetList == null || offsetList.isEmpty()) {
            throw new IllegalArgumentException("Invalid List of offsets for streamId " + getStream().getId());
        }
        if (offsetList.size() == 1) {
            return offsetList.get(0);
        }
        Map<String, String> reconciledOffsets = new HashMap<>();
        Map<String, String> mapDataOffsets = offsetList.get(0);
        Map<String, String> mapErrorOffsets = offsetList.get(1);
        mapDataOffsets.entrySet().forEach(entry -> {
            if(mapErrorOffsets.containsKey(entry.getKey())) {
                String errorOffset = mapErrorOffsets.get(entry.getKey());
                String dataOffset = entry.getValue();
                reconciledOffsets.put(entry.getKey(), getMinimumOffset(dataOffset, errorOffset,
                        getStream().getSourceConfig().getSystemType()));
            } else {
                reconciledOffsets.put(entry.getKey(), entry.getValue());
            }
        });

        mapErrorOffsets.entrySet().forEach(entry -> {
            if(!mapDataOffsets.containsKey(entry.getKey())) {
                reconciledOffsets.put(entry.getKey(), entry.getValue());
            }
        });
        return reconciledOffsets;
    }

    private String getMinimumOffset(String dataOffset, String errorOffset, StartStreamRequestDTO.SystemType systemType){
        switch (systemType){
            case KAFKA:
                return Integer.toString(Math.min(Integer.parseInt(dataOffset), Integer.parseInt(errorOffset)));
            case KINESIS:
                BigInteger dataOffsetSequenceNumber = new BigInteger(dataOffset);
                BigInteger errorOffsetSequenceNumber = new BigInteger(errorOffset);
                return dataOffsetSequenceNumber.min(errorOffsetSequenceNumber).toString();
            default:
                throw new UnsupportedOperationException(String.format("System type %s is not supported", systemType));
        }
    }

    @Override
    public void execute(Connection connection) {
        long startTime = System.currentTimeMillis();
        List<Map<String, String>> partitionOffsets = new LinkedList<>();
        Stream stream = this.getStream();
        String streamId = stream.getId();
        IngestQueryStatus queryStatus = null;
        String errorString = "";
        try {
            List<DataIngestQueryManager> queryManagers = queryManagers(stream);
            if(queryManagers.isEmpty()) {
                logger.info("No data to be ingested");
                return;
            }

            // this runs the query for both data and error ingestion
            for (DataIngestQueryManager queryManager : queryManagers) {
                queryStatus = queryManager.executeIngestQuery(stream, connection);
                if(queryStatus.getRuntimeError() != null) {
                    errorString = queryStatus.getErrorMessage();
                    logger.error("Failed to execute ingest for stream, streamId: {}, {}", streamId, queryStatus.getRuntimeError());
                    // Note: this moves to finally block where the error is handled
                    return;
                }
                logger.info("execute() - streamId: {}, Offsets received: {}", streamId, stream.getStreamStatus().getCurrentIngestedOffsets());
                partitionOffsets.add(new HashMap<>(stream.getStreamStatus().getCurrentIngestedOffsets()));
            }
            
            //reconcile offsets of both data table and error table.
            Map<String, String> finalOffsets = reconcileOffsets(partitionOffsets);
            //update in the stream status
            stream
                .getStreamStatus()
                .getCurrentIngestedOffsets()
                .entrySet()
                .forEach(entry -> {
                    String value = finalOffsets.get(entry.getKey());
                    if (value != null ) {
                        stream.getStreamStatus().updateOffset(entry.getKey(), value);
                        stream.getStreamStatus().updateLastCommittedOffsets(entry.getKey(), value);
                    }
                });
            //finally send to management plane
            coordinatorManagerService.reportStreamOffsets(stream);
        } catch(CoordinatorManagerException e) {
            logger.error("Error committing offsets for stream, streamId: {}, {}", streamId, e);
            // Stream should not be stopped for failure to set offsets. No errors to be handled.
        } catch (Throwable e) {
            logger.error("Failed to execute ingest for stream, streamId: {}, {}", streamId, e);
            streamManager.handleStreamError(stream, StreamRuntimeError.UNCHECKED_ERROR, errorString);
        } finally {
            if(queryStatus != null && queryStatus.getRuntimeError() != null) {
                taskStatus.set(IngestTaskStatus.BLOCKED);
                streamManager.handleStreamError(stream, queryStatus.getRuntimeError(), errorString);
            } else {
                taskStatus.set(IngestTaskStatus.WAITING);
            }
        }
        long endTime = System.currentTimeMillis();
        logger.info("execute() - streamId: {}, time(ms):{}", streamId, endTime - startTime);
        recordBatchTunerService.reportIngestStats(streamId, endTime - startTime,
                stream.getStreamStatus().getLastIngestedRecordBatches());
    }

    @Override
    public String toString() {
        return "{ \"streamId\":\"" + this.getStream().getId()
                +"\", \"status\":\"" + this.getIngestTaskStatus()
                +"\"}";
    }
}
