package com.teradata.streams.sitecoordinator.ancillary;

import com.teradata.streams.sitecoordinator.exceptions.ResourceNotFoundException;
import com.teradata.streams.sitecoordinator.services.StreamMonitor;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.function.BiConsumer;
import java.util.function.Predicate;

public class RecordBatchTunerServiceImpl  implements RecordBatchTunerService {
    private static Logger logger = LoggerFactory.getLogger(RecordBatchTunerServiceImpl.class);
    private Map<String, LinkedList<StreamRecordsIngestStats>> ingestStatsToStreamId;
    private Map<String, Integer> suggestedBatchesToStreamId;

    @Autowired
    private StreamMonitor streamMonitor;

    @Value("${site-coordinator.stream.tuner.schedulingInterval:60}")
    private long schedulingInterval;

    @Value("${site-coordinator.stream.tuner.initialDelay:300}")
    private long initialDelay;

    @Value("${site-coordinator.stream.db.maxConnectionsToPoolCount:1}")
    private int numberOfConnections;

    @Value("${site-coordinator.site.worker.byte.buffer.queue.size:400}")
    private int maxRecordBatchesPerWorker;

    @Value("${site-coordinator.site.worker.min.queue.size:10}")
    private int minRecordBatchesPerWorker;

    @Value("${site-coordinator.stream.db.latencyLimit:10000}")
    private long latencyLimitMs;

    @Value("${site-coordinator.stream.tuner.window:60000}")
    private long window;

    private long latencyThresholdPerStreamMs;

    private ScheduledExecutorService asyncProcessor;

    public static class StreamLatencyRecordBatchesAverage {
        public String streamId;
        public long latency;
        public int recordBatches;

        public StreamLatencyRecordBatchesAverage(String streamId, long latency, int recordBatches) {
            this.streamId = streamId;
            this.latency = latency;
            this.recordBatches = recordBatches;
        }
    }

    @Override
    public void init() {
        if(asyncProcessor == null) {
            asyncProcessor = Executors.newSingleThreadScheduledExecutor();
            asyncProcessor.scheduleWithFixedDelay(() -> tuner(), initialDelay, schedulingInterval, TimeUnit.SECONDS);
        }
    }

    public RecordBatchTunerServiceImpl() {
        ingestStatsToStreamId = new HashMap<>();
        suggestedBatchesToStreamId = new HashMap<>();
    }

    /**
     * Enumerate over utilized streams
     * @param streamLatencyRecordBatchesToStreamId
     * @param condition
     * @return
     */
    public List<StreamLatencyRecordBatchesAverage> enumerateOverUtilizedStreams(Map<String, StreamLatencyRecordBatchesAverage> streamLatencyRecordBatchesToStreamId,
                                                                                Predicate<Long> condition) {
        List<StreamLatencyRecordBatchesAverage> overUtilizedStreams = new ArrayList<>();
        streamLatencyRecordBatchesToStreamId.entrySet().stream().forEach(entry -> {
            if(condition.test(entry.getValue().latency)) {
                overUtilizedStreams.add(entry.getValue());
            }
        });
        return overUtilizedStreams;
    }

    /**
     * Enumerate under utilized streams
     * @param streamLatencyRecordBatchesToStreamId
     * @return
     */
    public List<StreamLatencyRecordBatchesAverage> enumerateUnderUtilizedStreams(Map<String, StreamLatencyRecordBatchesAverage> streamLatencyRecordBatchesToStreamId) {
        List<StreamLatencyRecordBatchesAverage> underUtilizedStreams = new ArrayList<>();
        streamLatencyRecordBatchesToStreamId.entrySet().stream().forEach(entry -> {
            if(!suggestedBatchesToStreamId.containsKey(entry.getKey())) {
                return;
            } else if(entry.getValue().recordBatches >= suggestedBatchesToStreamId.get(entry.getKey())) {
                underUtilizedStreams.add(entry.getValue());
            }
        });
        return underUtilizedStreams;
    }

    /**
     * Process the ingest stats for each stream return a map of stream id to
     * average stats in the previous window
     * @return
     */
    public Map<String, StreamLatencyRecordBatchesAverage> processIngestStats() {
        final Map<String, StreamLatencyRecordBatchesAverage> streamLatencyRecordBatchesToStreamId = new HashMap<>();
        long currentProcessingTime = System.currentTimeMillis();
        List<String> deletedStreams = new ArrayList<>();
        ingestStatsToStreamId.entrySet().stream().forEach(entry -> {
            if(!streamMonitor.isStreamExists(entry.getKey())) {
                logger.debug("Stream does not exist:{}", entry.getKey());
                suggestedBatchesToStreamId.remove(entry.getKey());
                deletedStreams.add(entry.getKey());
                return;
            }
            //Prune the list, remove entries older than a minute
            LinkedList<StreamRecordsIngestStats> dataList = entry.getValue();
            for(; !dataList.isEmpty();) {
                StreamRecordsIngestStats item = dataList.peek();
                if(item.getTimestampMs() > currentProcessingTime - window) {
                    break;
                }
                dataList.removeFirst();
            }
            //Sum up the latencies within the one minute interval
            long latencySum = 0L;
            int recordBatchesSum = 0;
            int dlSize = dataList.size();
            for(int i=0; i<dlSize; i++) {
                StreamRecordsIngestStats item = dataList.get(i);
                latencySum += item.getLatencyMs();
                recordBatchesSum += item.getRecordBatches();
            }
            //Compute the average latency of this stream in the past one minute
            if(dlSize == 0) {
                streamLatencyRecordBatchesToStreamId.remove(entry.getKey());
                return;
            }
            long avg = latencySum / dlSize;
            int rbAvg = recordBatchesSum / dlSize;
            streamLatencyRecordBatchesToStreamId.put(entry.getKey(), new StreamLatencyRecordBatchesAverage(entry.getKey(), avg, rbAvg));
            logger.debug("(streamId, avg_record_batches, avg_latency) => ({}, {}, {})",
                    entry.getKey(), rbAvg, avg);
        });

        for(String streamId : deletedStreams) {
            ingestStatsToStreamId.remove(streamId);
        }
        return streamLatencyRecordBatchesToStreamId;
    }

    /**
     * Decreases the number of record batches for candidate stream by shaving off
     * the excess latency
     * @param overUtilizedStreams
     * @param overflow
     */
    public void decreaseRecordBatches(List<StreamLatencyRecordBatchesAverage> overUtilizedStreams, final long overflow) {
        long totalWeight = overUtilizedStreams.stream().mapToLong(item -> item.latency).sum();
        overUtilizedStreams.forEach(item -> {
            long knockOff = (item.latency * overflow) / totalWeight;
            long finalLatency = item.latency - knockOff;
            int priorBatches = item.recordBatches;
            int resultBatchSize = (int)(priorBatches * finalLatency / item.latency);
            logger.debug("streamId:{}, knockOff:{}, latency:{}, finalLatency:{}, priorBatches:{}", item.streamId,
                    knockOff, item.latency, finalLatency, priorBatches);
            try {
                int numberOfWorkers = streamMonitor.getStream(item.streamId).getStreamAllocationPlan().numberOfWorkers();
                resultBatchSize = resultBatchSize / numberOfWorkers;
                logger.debug("(streamId, priorBatches, batchesPerWorker):({}, {}, {})", item.streamId, priorBatches, resultBatchSize);
            } catch (ResourceNotFoundException e) {
                logger.error("Could not get stream" + e);
                return;
            }
            logger.debug("streamId:{}, batchSizePerWorker:{}", item.streamId, resultBatchSize);
            suggestedBatchesToStreamId.put(item.streamId, resultBatchSize < minRecordBatchesPerWorker ? minRecordBatchesPerWorker : resultBatchSize);
        });
    }

    protected BiConsumer<List<StreamLatencyRecordBatchesAverage>, Long> scaleDownRecordBatches() {
        return (offendingStreams, excess) -> {
            decreaseRecordBatches(offendingStreams, excess);
        };
    }

    /**
     * Increases the number of record batches for candidate stream by distributing
     * the excessBandwidth
     * @param candidateStreams
     * @param excessBandwidth
     */
    public void increaseRecordBatches(List<StreamLatencyRecordBatchesAverage> candidateStreams, long excessBandwidth) {
        long totalWeight = candidateStreams.stream().mapToLong(item -> item.latency).sum();
        long inverseWeight = candidateStreams.stream().mapToLong(item -> totalWeight/item.latency).sum();
        for(StreamLatencyRecordBatchesAverage item : candidateStreams) {
            long knockOff = (totalWeight*excessBandwidth)/(item.latency * inverseWeight);
            long finalLatency = item.latency + knockOff;
            int priorBatches = item.recordBatches;
            logger.debug("streamId:{}, knockOff:{}, latency:{}, finalLatency:{}, priorBatches:{}", item.streamId,
                    knockOff, item.latency, finalLatency, priorBatches);
            int resultBatchSize = (int)(priorBatches * finalLatency / item.latency);
            try {
                int numberOfWorkers = streamMonitor.getStream(item.streamId).getStreamAllocationPlan().numberOfWorkers();
                resultBatchSize = resultBatchSize / numberOfWorkers;
            } catch (ResourceNotFoundException e) {
                logger.error("Could not get stream" + e);
                return;
            }
            logger.debug("streamId:{}, batchSizePerWorker:{}", item.streamId, resultBatchSize);
            suggestedBatchesToStreamId.put(item.streamId, resultBatchSize > maxRecordBatchesPerWorker ? maxRecordBatchesPerWorker : resultBatchSize);
        }
    }

    protected BiConsumer<List<StreamLatencyRecordBatchesAverage>, Long> scaleUpRecordBatches() {
        return (candidateStreams, excessBandWidth) -> {
            increaseRecordBatches(candidateStreams, excessBandWidth);
        };
    }

    /**
     * This method encapsulates the tuning algorithm flow
     */
    public void tuner() {
        int numberOfActiveStreams = ingestStatsToStreamId.size();
        logger.debug("Active streams/connections:{}/{}", numberOfActiveStreams, numberOfConnections);

        //Calculate average latency and record batches for all streams in previous window
        final Map<String, StreamLatencyRecordBatchesAverage> streamLatencyRecordBatchesToStreamId = processIngestStats();

        if(numberOfActiveStreams <= numberOfConnections) {
            logger.debug("Active streams <= numberOfConnections: {}/{}", numberOfActiveStreams, numberOfConnections);
            return;
        }

        //Calculate latency threshold per stream
        latencyThresholdPerStreamMs = (latencyLimitMs * numberOfConnections)/numberOfActiveStreams;
        long totalLatencyMs = streamLatencyRecordBatchesToStreamId.entrySet().stream()
                .mapToLong(entry -> entry.getValue().latency).sum();
        logger.debug("Latency threshold per stream:{}, total_latency in (ms) :{}", latencyThresholdPerStreamMs, totalLatencyMs);

        long excess = 0L;
        List<StreamLatencyRecordBatchesAverage> candidateStreams = null;
        BiConsumer<List<StreamLatencyRecordBatchesAverage>, Long> regulateRecordBatches = null;
        //Latency threshold condition
        if(totalLatencyMs < latencyLimitMs * numberOfConnections) {
            //This is the scale up scenario
            //increase record batches of underutilized streams if there are no over utilized streams
            candidateStreams = enumerateOverUtilizedStreams(streamLatencyRecordBatchesToStreamId,
                    val -> val > latencyLimitMs);

            if(!candidateStreams.isEmpty()) {
                for (StreamLatencyRecordBatchesAverage slt : candidateStreams) {
                    excess+= (slt.latency - latencyLimitMs);
                }
                regulateRecordBatches = scaleDownRecordBatches();
            } else {
                candidateStreams = enumerateUnderUtilizedStreams(streamLatencyRecordBatchesToStreamId);
                logger.debug("Number of under utilized streams:{}", candidateStreams.size());
                excess = latencyLimitMs * numberOfConnections - totalLatencyMs;
                regulateRecordBatches = scaleUpRecordBatches();
            }
        } else {
            //This is the scale down scenario
            //decrease record batches of over utilized streams
            candidateStreams = enumerateOverUtilizedStreams(streamLatencyRecordBatchesToStreamId,
                    val -> val > latencyThresholdPerStreamMs);
            logger.debug("Number of over utilized streams:{}", candidateStreams.size());
            excess = totalLatencyMs - (latencyLimitMs * numberOfConnections);
            regulateRecordBatches = scaleDownRecordBatches();
        }
        regulateRecordBatches.accept(candidateStreams, excess);
    }

    /**
     * Suggests the number of record batches per worker for each stream
     * @param streamId
     * @return
     */
    @Override
    public int getSuggestedBatchesPerWorker(String streamId) {
        if(!suggestedBatchesToStreamId.containsKey(streamId)) {
            logger.debug("Stream not found, returning default");
            return maxRecordBatchesPerWorker;
        }
        return suggestedBatchesToStreamId.get(streamId);
    }

    Map<String, Integer> suggestedRecordBatchesMap() {
        return suggestedBatchesToStreamId;
    }

    /**
     * This method is used to report ingest stats
     * @param streamId
     * @param ingestLatencyMs
     * @param batchesIngested
     */
    @Override
    public void reportIngestStats(String streamId, long ingestLatencyMs, int batchesIngested) {
        logger.debug("streamId:{}, latency:{}, batches:{}", streamId, ingestLatencyMs, batchesIngested);
        LinkedList<StreamRecordsIngestStats> statsList = ingestStatsToStreamId.getOrDefault(streamId, new LinkedList<>());
        statsList.add(new StreamRecordsIngestStats(ingestLatencyMs, batchesIngested, System.currentTimeMillis()));
        ingestStatsToStreamId.putIfAbsent(streamId, statsList);
    }

    /**
     * Shut down the asyn scheduled executor
     */
    @Override
    public void shutDown() {
        asyncProcessor.shutdownNow();
    }
}