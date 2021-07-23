package com.teradata.streams.sitecoordinator.services.scheduler;

import java.util.Comparator;
import java.util.PriorityQueue;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Encapsulates a queue for {@link IngestTask}. PriorityQueue is used to order
 * the IngestTasks based on their priorities
 * 
 * @author sp186129
 *
 */
public class TaskQueue {

    private static Logger logger = LoggerFactory.getLogger(TaskQueue.class);
    // using synchronization primitives
    private PriorityQueue<IngestTask> readyQueue;
    private ScheduledExecutorService queueSnapshotter;

    private Comparator<IngestTask> strategy = (task1, task2) -> {
        return task1.schedulingCriteria() < task2.schedulingCriteria() ? -1 : 1;
    };

    /**
     * Default constructor, initializes a priority queue
     */
    public TaskQueue() {
        readyQueue = new PriorityQueue<>(strategy);
        queueSnapshotter = Executors.newSingleThreadScheduledExecutor();
    }

    public String snapshotQueue() {
        StringBuilder sb = new StringBuilder();
        sb.append("[");
        synchronized (readyQueue) {
            readyQueue.iterator().forEachRemaining(ingestTask -> {
                sb.append(ingestTask.toString());
                sb.append(",");
            });
        }
        sb.append("]");
        return sb.toString();
    }

    public IngestTask peek() {
        IngestTask ingestTask = null;
        long startTime = System.currentTimeMillis();
        synchronized (readyQueue) {
            ingestTask = readyQueue.peek();
        }
        long endTime = System.currentTimeMillis();
        logger.debug("peek() - time(ms):{}", endTime - startTime);
        return ingestTask;
    }

    public IngestTask poll() {
        IngestTask ingestTask = null;
        long startTime = System.currentTimeMillis();
        synchronized (readyQueue) {
            ingestTask = readyQueue.poll();
        }
        long endTime = System.currentTimeMillis();
        logger.debug("poll() - time(ms):{}", endTime - startTime);
        return ingestTask;
    }

    public void offer(IngestTask task) {
        long startTime = System.currentTimeMillis();
        synchronized (readyQueue) {
            readyQueue.offer(task);
        }
        long endTime = System.currentTimeMillis();
        logger.debug("offer() - time(ms):{}", endTime - startTime);
    }

    public int size() {
        synchronized (readyQueue) {
            return readyQueue.size();
        }
    }

    public void init() {
        Runnable loop = () -> logger.debug("Snapshot:{}", snapshotQueue());
        queueSnapshotter.scheduleWithFixedDelay(loop, 5, 10,
                TimeUnit.MINUTES);
    }

    public void destroy() {
        queueSnapshotter.shutdownNow();
    }
}
