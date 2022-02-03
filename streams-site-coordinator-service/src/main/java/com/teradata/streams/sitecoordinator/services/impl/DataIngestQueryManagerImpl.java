package com.teradata.streams.sitecoordinator.services.impl;

import com.teradata.streams.api.common.internal.metrics.MetricEventDto;
import com.teradata.streams.sitecoordinator.dto.stream.RecordFieldTranslationRuleDTO;
import com.teradata.streams.sitecoordinator.exceptions.IngestExecutionException;
import com.teradata.streams.sitecoordinator.exceptions.InvalidConfigException;
import com.teradata.streams.sitecoordinator.exceptions.InvalidConnectionStateException;
import com.teradata.streams.sitecoordinator.exceptions.StreamRuntimeError;
import com.teradata.streams.sitecoordinator.models.Stream;
import com.teradata.streams.sitecoordinator.services.MetricService;
import com.teradata.streams.sitecoordinator.util.QueryBandBuilder;
import io.micrometer.core.instrument.DistributionSummary;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Tag;
import io.micrometer.core.instrument.Timer;
import org.apache.commons.lang3.mutable.MutableDouble;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

@Service("dataIngestQueryManager")
public class DataIngestQueryManagerImpl extends AbstractIngestQueryManagerImpl {
    private static final Logger logger = LoggerFactory.getLogger(DataIngestQueryManagerImpl.class);

    @Autowired
    private MetricService metricService;

    private static final String MAX_LATENCY_KEY = "Max_Latency_Milliseconds";
    private static final String AVERAGE_LATENCY_KEY = "Average_Latency_Milliseconds";
    private static final String THROUGHPUT_KEY = "Ingest_Rate_Count_Records_Per_Second";

    // Insert select query would take a maximum of 1 minute to execute.
    // in the unlikely scenario that the query takes longer
    // the query timeout(seconds) will timeout the query execution and 
    // the query will be aborted.
    // Also the insert select would be retried if the query times out as its a re-triable error.
    // The error Code for timeout is 802
    @Value("${site-coordinator.ingestion.timeout: 600}")
    private int ingestionTimeoutSeconds ;

    /**
     * Micrometer needs an object to track so this map holds the latency/throughput stats. 
     * The map contains: stream id -> (micrometer gauge name -> MutableDouble)
     * (e.g. stream123 -> {latency.avg -> 0.55})
     */
    private final Map<String, Map<String, MutableDouble>> streamGauges = new HashMap<>();
    private static final String MICROMETER_MAX_LATENCY = "latency.max";
    private static final String MICROMETER_AVG_INTERNAL_LATENCY = "latency.internal.avg";
    private static final String MICROMETER_AVG_LATENCY = "latency.avg";
    private static final String MICROMETER_THROUGHPUT = "throughput";

    public DataIngestQueryManagerImpl(MeterRegistry meterRegistry) {
       super(meterRegistry);
    }
    
    protected int executeIngest(Stream stream, Connection connection) throws InvalidConnectionStateException, 
            IngestExecutionException {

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
        String query = generateInsertSelectSQL(databaseName, tableName, streamId, columnNames);

        if(connection == null){
            throw new InvalidConnectionStateException( "Connection parameter is null");
        }

        // Execute Update
        try(PreparedStatement preparedStatement  = connection.prepareStatement(query)) {
            // Blocking update - waits for all the ingest sequence to complete via QG - site coordinator - workers
            logger.info("executeIngest() -> preparedStatement.executeUpdate().. - streamId: {}", streamId);
            
            // Setup some metrics
            String sourceSystemType = stream.getSourceConfig().getSystemType().name();
            List<Tag> tags = List.of(Tag.of("stream.id", streamId), Tag.of("source.system.type", sourceSystemType),
                    Tag.of("database.name", databaseName), Tag.of("table.name", tableName));
            Timer timer = meterRegistry.timer("insert.select.timer", tags);
            DistributionSummary summary = meterRegistry.summary("insert.select.summary", tags);

            // apply query.band
            QueryBandBuilder band = new QueryBandBuilder(stream);
            band.apply(connection);

            // set query timeout
            preparedStatement.setQueryTimeout(ingestionTimeoutSeconds);

            // Execute the statement and record it. The timer records the total time of the query and the number of 
            // times it has been called. The summary records the total number of rows updated and the number of calls. 
            // The two metrics can provide throughput (such as queries per time interval).
            int rowsUpdated = timer.recordCallable(preparedStatement::executeUpdate);
            summary.record(rowsUpdated);
            
            logger.info("executeIngest() -> preparedStatement.executeUpdate() - streamId: {}, Records imported into table: {}.{},  count: {}", streamId, databaseName, tableName, rowsUpdated);
            return rowsUpdated;
        } catch (SQLException sqlException) {
            logger.error("Failed to execute Ingest - INSERT SELECT, streamId: {}, errorCode: {} error: {}", streamId, sqlException.getErrorCode(),sqlException.getSQLState(), sqlException);
            throw new IngestExecutionException(String.format("Failed to execute Ingest - INSERT SELECT errorCode: %s, sqlState: %s, error Message; %s",
                    sqlException.getErrorCode(),sqlException.getSQLState(), sqlException.getMessage()), sqlException.getErrorCode(), sqlException);
        } catch (Exception ex) {
            // This is unlikely to be reached. In order to time the execution of the prepared statement with Micrometer,
            // Micrometer requires executeUpdate() to be wrapped in a Callable and Callable may throw an Exception.
            logger.error("Failed to execute Ingest - streamId: {}, INSERT SELECT, Exception thrown by executeUpdate, error: {}", streamId, ex);
            throw new IngestExecutionException("Failed to execute Ingest - INSERT SELECT, Exception thrown by executeUpdate");
        }
    }

    @Override
    protected void updateStreamIngestStatus(Stream stream, final int ingestedCount, StreamRuntimeError streamRuntimeError) throws InvalidConfigException {
        if (ingestedCount > 0) {
            stream.getStreamStatus().setRecordsExportedTimestamp(System.currentTimeMillis(), false);
        }
        streamManager.updateIngestStatus(stream.getId(), ingestedCount, 0, streamRuntimeError);
    }

    @Override
    protected void postIngestMetrics(Stream stream, int ingestedCount) {
        logger.trace("Ingested {} valid records", ingestedCount);
        MetricEventDto.MetricStatistic statistic =
                metricService.generateMetricStatistic(MetricServiceImpl.INGESTED_COUNT_STATISTICS_KEY,
                        ingestedCount);
        MetricEventDto metricEventDto = metricService.generateMetricEventDto(stream.getId(), null, statistic);
        
        int ingestedBytes = (int) stream.getStreamStatus().getBytesExported();
        MetricEventDto.MetricStatistic bytesStatistic
                = metricService.generateMetricStatistic(MetricServiceImpl.INGESTED_BYTES_STATISTICS_KEY, ingestedBytes);
        metricEventDto.addStatistic(bytesStatistic);
        
        addMetricStatistics(stream, metricEventDto);
        logger.trace("Posting ingestion metrics to Management plane {}", metricEventDto);
        metricService.postMetric(metricEventDto);
        
        stream.getStreamStatus().clearCurrentExportStats(false);
    }
    
    private void addMetricStatistics(Stream stream, MetricEventDto metricEventDto) {
        long maxLatency = stream.getStreamStatus().getMaxLatencyMs();
        long avgInternalLatency = stream.getStreamStatus().getAverageInternalLatencyMs();
        long averageLatency = stream.getStreamStatus().getAverageLatencyMs();
        double throughput = stream.getStreamStatus().getThroughput();

        addMicrometerMetrics(maxLatency, avgInternalLatency, averageLatency, throughput, stream.getId());

        MetricEventDto.MetricStatistic maxLatencyStat = new MetricEventDto.MetricStatistic();
        maxLatencyStat.setKey(MAX_LATENCY_KEY);
        maxLatencyStat.setValue((int) maxLatency);
        metricEventDto.addStatistic(maxLatencyStat);

        MetricEventDto.MetricStatistic averageLatencyStat = new MetricEventDto.MetricStatistic();
        averageLatencyStat.setKey(AVERAGE_LATENCY_KEY);
        averageLatencyStat.setValue((int) averageLatency);
        metricEventDto.addStatistic(averageLatencyStat);

        MetricEventDto.MetricStatistic throughputStat = new MetricEventDto.MetricStatistic();
        throughputStat.setKey(THROUGHPUT_KEY);
        throughputStat.setValue((int) throughput);
        metricEventDto.addStatistic(throughputStat);

        logger.debug("maxLatency={}, averageLatency={}, avgInternalLatency={}, throughput={}, streamId={}", 
                maxLatency, averageLatency, avgInternalLatency, throughput, stream.getId());
    }

    private void addMicrometerMetrics(long maxLatency, long avgInternalLatency, long averageLatency, double throughput, 
                                      String streamId) {
        if (streamGauges.containsKey(streamId)) {
            Map<String, MutableDouble> metrics = streamGauges.get(streamId);
            metrics.get(MICROMETER_MAX_LATENCY).setValue(maxLatency);
            metrics.get(MICROMETER_AVG_INTERNAL_LATENCY).setValue(avgInternalLatency);
            metrics.get(MICROMETER_THROUGHPUT).setValue(throughput);
            metrics.get(MICROMETER_AVG_LATENCY).setValue(averageLatency);
        } else {
            MutableDouble maxLatencyLong = new MutableDouble(maxLatency);
            MutableDouble averageLatencyLong = new MutableDouble(averageLatency);
            MutableDouble throughputLong = new MutableDouble(throughput);
            MutableDouble avgInternalLatencyLong = new MutableDouble(avgInternalLatency);
            
            Map<String, MutableDouble> metrics = new HashMap<>();
            metrics.put(MICROMETER_MAX_LATENCY, maxLatencyLong);
            metrics.put(MICROMETER_AVG_LATENCY, averageLatencyLong);
            metrics.put(MICROMETER_THROUGHPUT, throughputLong);
            metrics.put(MICROMETER_AVG_INTERNAL_LATENCY, avgInternalLatencyLong);
            streamGauges.put(streamId, metrics);

            List<Tag> tags = List.of(Tag.of("stream.id", streamId));
            meterRegistry.gauge(MICROMETER_MAX_LATENCY, tags, maxLatencyLong);
            meterRegistry.gauge(MICROMETER_AVG_LATENCY, tags, averageLatencyLong);
            meterRegistry.gauge(MICROMETER_AVG_INTERNAL_LATENCY, tags, avgInternalLatencyLong);
            meterRegistry.gauge(MICROMETER_THROUGHPUT, tags, throughputLong);
        }
    }
}
