package com.teradata.streams.sitecoordinator.services.impl;

import com.teradata.streams.sitecoordinator.dto.worker.*;
import com.teradata.streams.sitecoordinator.dto.worker.ErrorAggregate.ErrorClassification;
import com.teradata.streams.sitecoordinator.dto.worker.ErrorThreshold.ErrorActionThreshold;
import com.teradata.streams.sitecoordinator.services.ErrorAggregatorService;
import com.teradata.streams.sitecoordinator.services.SiteCoordinatorSchedulerService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import java.util.HashMap;
import java.util.LinkedList;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Error aggregator service, aggregates all errors from all streams. This implementation uses same aggregation
 * interval for all streams. After aggregating the errors over the configured time interval the error rate is
 * calculated for every stream, if the error rate exceeds configured error thresholds for the stream an action
 * is executed by submitting the action to the internal SiteCoordinatorScheduler.
 *
 * @author sp186129
 */
@Service
public class ErrorAggregatorServiceImpl implements ErrorAggregatorService {

    private static Logger log = LoggerFactory.getLogger(ErrorAggregatorServiceImpl.class);

    public static long DEFAULT_INITIAL_DELAY_MS = 2 * 60 * 1000;
    public static long DEFAULT_AGGREAGATE_PERIOD_MS = 5 * 60 * 1000;

    @Autowired
    private SiteCoordinatorSchedulerService defaultSiteCoordinatorScheduler;

    @Value("${site-coordinator.site.erroraggregation.enabled:false}")
    private boolean errorAggregationEnabled;

    private long aggregateWindowInMs;
    /**
     * Don't have to aggregate errors at a partition level. This is a map of streamId
     * to a List of ErrorDefinition. The error definition list is updated and pruned as per
     * the aggregate window
     */
    Map<String, LinkedList<ErrorDefinitionDTO>> aggregateMap;

    LinkedBlockingQueue<String> workQueue;
    private ReentrantLock eqLock;
    ExecutorService es;

    /**
     * Aggregate errors based on timestamp in a sliding window fashion
     * This implementation is aggregating over the entire stream.
     */

    Runnable aggregator = () -> {
        log.debug("the error Aggregator service is set to {} ", errorAggregationEnabled);
        while (errorAggregationEnabled) {
            try {
                /**
                 * workQueue has the streamId whose errors have to be aggregated
                 */
                final String streamId = workQueue.take();
                log.debug("Aggregating for stream, streamId: {}, Aggregation window(ms): {}", streamId, aggregateWindowInMs);
                LinkedList<ErrorDefinitionDTO> errorQueue = aggregateMap.get(streamId);

                /**
                 * Lock the error definition queue, threads can be concurrently adding to the
                 * error definition list.
                 */
                eqLock.lock();
                /**
                 * Remove errors from the list which do not fall within the aggregate window
                 * interval
                 */
                long currentTime = System.currentTimeMillis();
                while (!errorQueue.isEmpty()) {
                    ErrorDefinitionDTO edto = errorQueue.peek();
                    log.debug("streamId: {}, window: {}", streamId, System.currentTimeMillis() - edto.getTimestamp());
                    if (currentTime - edto.getTimestamp() > aggregateWindowInMs) {
                        errorQueue.removeFirst();
                    } else {
                        break;
                    }
                }

                if (errorQueue.isEmpty())
                    continue;

                /**
                 * Create an ErrorAggregate object and report the ErrorAggregate
                 */
                final ErrorAggregate eag = new ErrorAggregate();
                eag.setStreamId(streamId);
                eag.setStartTime(errorQueue.peekFirst().getTimestamp());
                eag.setEndTime(errorQueue.peekLast().getTimestamp());

                Map<ErrorCategory, Integer> errorPerCategory = new HashMap<>();
                //Queue will have items only in this window
                errorQueue.forEach(edto -> {
                    /*This is to filter out empty error objects, there will be empty error
                     *  objects which only report total consumed records
                     */
                    if (edto.getErrorCategory() != null) {
                        int val = errorPerCategory.getOrDefault(edto.getErrorCategory(), 0);
                        errorPerCategory.put(edto.getErrorCategory(), val + 1);
                        eag.setTotalErrors(eag.getTotalErrors() + 1);
                    }
                    eag.setTotalConsumed(eag.getTotalConsumed() + edto.getTotalConsumed());
                });

                eqLock.unlock();

                List<ErrorClassification> ecl = new LinkedList<>();
                for (Entry<ErrorCategory, Integer> entry : errorPerCategory.entrySet()) {
                    ErrorClassification ec = eag.new ErrorClassification();
                    double perCategoryErrorRate = (double) entry.getValue() / (double) eag.getTotalConsumed();
                    ec.errorCategory = entry.getKey();
                    ec.errorRate = perCategoryErrorRate;
                    ecl.add(ec);
                }
                eag.setErrorClassification(ecl);
                double totalErrorRate = (double) eag.getTotalErrors() / (double) eag.getTotalConsumed();
                eag.setErrorRate(totalErrorRate);

                /**
                 * Get error threshold from control. If total error rate is greater than equal to error thresholds
                 * then submit relevant actions to the Site coordinator scheduler
                 */
                ErrorThreshold et = getErrorThreshold(streamId);
                et.actionThresholds.forEach(threshold -> {
                    if (eag.getErrorRate() >= threshold.errorThreshold) {
                        defaultSiteCoordinatorScheduler.submit(streamId, threshold.streamAction);
                    }
                });

                /**
                 * Report error aggregate to control plane
                 */
                reportErrorAggreagtes(eag);
            } catch (InterruptedException ie) {
                log.warn("Thread interrupted, error: {}", ie);
            }
        }
    };

    public void init() {
        aggregateMap = new ConcurrentHashMap<>();
        eqLock = new ReentrantLock(true);
        workQueue = new LinkedBlockingQueue<>();
        es = Executors.newSingleThreadExecutor();
        es.submit(aggregator);
    }

    public ErrorAggregatorServiceImpl() {
        aggregateWindowInMs = DEFAULT_AGGREAGATE_PERIOD_MS;
        init();
    }

    public ErrorAggregatorServiceImpl(final long aggreagtePeriod) {
        aggregateWindowInMs = aggreagtePeriod;
        init();
    }

    /**
     * Fetch predefined error threshold for a stream from the control plane
     *
     * @param streamId
     * @return
     */
    private ErrorThreshold getErrorThreshold(String streamId) {
        //Get ErrorThreshold object for this stream from control plane
        ErrorThreshold et = new ErrorThreshold();
        et.setStreamId("streamId");
        List<ErrorActionThreshold> eatl = new LinkedList<>();
        ErrorActionThreshold eat = et.new ErrorActionThreshold();
        eat.setErrorThreshold(50.0);
        eat.setStreamAction(SiteCoordinatorAction.STOP_STREAM);
        eatl.add(eat);
        et.setActionThresholds(eatl);
        return et;
    }

    /**
     * Serialize error aggreagtes to json and post error aggreagtes to control plane
     *
     * @param errorAggregate
     */
    protected void reportErrorAggreagtes(ErrorAggregate errorAggregate) {
        //TODO : serialize and report error aggregates to control plane
        log.debug("Aggregate: {}", errorAggregate);

//		try {
//			log.info("Aggregate: {}", JsonUtil.serializeAsString(errorAggregate));
//		} catch (JsonProcessingException e) {
//			// TODO Auto-generated catch block
//			e.printStackTrace();
//		}
    }

    public static void mergeList(LinkedList<ErrorDefinitionDTO> internal, List<ErrorDefinitionDTO> errorsList) {
        int i = 0, j = 0;
        for (i = 0, j = 0; i < internal.size() && j < errorsList.size(); i++) {
            long ts1 = internal.get(i).getTimestamp();
            long ts2 = errorsList.get(j).getTimestamp();
            if (ts1 > ts2) {
                internal.add(i, errorsList.get(j));
                j++;
            }
        }
        if (j < errorsList.size()) {
            for (; j < errorsList.size(); j++) {
                internal.add(errorsList.get(j));
            }
        }
    }

    public void reportError(String streamId, List<ErrorDefinitionDTO> errorsList) {

        if(!errorAggregationEnabled) {
            return;
        }

        if (errorsList == null || errorsList.isEmpty() || streamId == null || streamId.isBlank()) {
            log.error("Illegal argument, streamId: {}", streamId);
            throw new IllegalArgumentException("Null parameter ErrorDefinitionDTO");
        }

        log.info("Reporting error for stream, streamId: {}", streamId);
        LinkedList<ErrorDefinitionDTO> internal = aggregateMap.getOrDefault(streamId, new LinkedList<>());
        eqLock.lock();
        if (internal.isEmpty()) {
            internal.addAll(errorsList);
        } else {
            mergeList(internal, errorsList);
        }
        if (!aggregateMap.containsKey(streamId)) {
            aggregateMap.put(streamId, internal);
        }
        eqLock.unlock();

        try {
            workQueue.put(streamId);
        } catch (InterruptedException e) {
            log.error("Could not add item to queue, streamId: {}", streamId);
        }
    }

}
