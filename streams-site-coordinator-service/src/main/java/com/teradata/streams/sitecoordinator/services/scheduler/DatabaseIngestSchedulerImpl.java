package com.teradata.streams.sitecoordinator.services.scheduler;

import java.sql.Connection;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

import javax.annotation.PostConstruct;

import com.teradata.streams.sitecoordinator.exceptions.DBPoolConnectionLimitException;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Tags;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.core.env.Environment;

import com.teradata.streams.sitecoordinator.exceptions.IngestSchedulerException;
import com.teradata.streams.sitecoordinator.exceptions.InvalidConnectionStateException;
import com.teradata.streams.sitecoordinator.exceptions.InvalidStateException;
import com.teradata.streams.sitecoordinator.services.DBConnectionPool;
import com.teradata.streams.sitecoordinator.services.DatabaseIngestScheduler;
import com.teradata.streams.sitecoordinator.services.scheduler.IngestTask.IngestTaskStatus;

/**
 * A scheduler which facilitates the scheduling of database ingest tasks.
 * Schedule m tasks on n resources. Where m = IngestTask and n = Number of
 * Database connections.
 * 
 * @author sp186129
 */
public class DatabaseIngestSchedulerImpl implements DatabaseIngestScheduler {

    private static Logger logger = LoggerFactory.getLogger(DatabaseIngestSchedulerImpl.class);
    private static final int ONE_SECONDS_MS = 1000;
    private static final int MAX_RETRIES_WHEN_BLOCKING = 60;

    private int maxThreadPoolSize;

    private long schedulingIntervalMs;

    private long initialDelayMs;

    //used by unit tests
    public static final int DEFAULT_SCHEDULING_INTERVAL_MS = 500;
    public static final int DEFAULT_INITIAL_DELAY_MS = 1000;
    
    private Map<String, IngestTask> taskMap;

    private DBConnectionPool connectionPool;
    
    private ExecutorService taskExecutor;
    private ScheduledExecutorService schedule;
    private TaskQueue ingestTaskQueue;
    private volatile boolean stop;
    
    private final MeterRegistry meterRegistry;

    /**
     * The scheduler logic. 
     * 1.Picks tasks from the readyQueue 
     * 2.Acquires a connection from the connection pool 
     * 3.Hands off the task and the connection
     * to a Java thread from a thread pool.
     * 
     * @return
     */
    void executeIngestTasks() {
        while (!stop) {
            IngestTask streamTask = ingestTaskQueue.poll();

            if (streamTask == null) {
                break;
            }

            logger.debug("schedule loop - streamId: {}, status: {}, ready: {}, queueSize", streamTask.getStream().getId(),
                    streamTask.getIngestTaskStatus(), streamTask.isRunnable(), ingestTaskQueue.size());
            if (!streamTask.isRunnable()) {
                logger.warn("Task was not ready: {}", streamTask.getStream().getId());
                continue;
            }

            Connection connection = null;
            try {
                connection = connectionPool.getJDBCConnection(streamTask.getStream());
            } catch (InvalidConnectionStateException ice) {
                //This exception is thrown if the connection for this stream is busy
                logger.error("scheduleLoop() - acquire connection error: {}", ice);
                // bump the scheduling criteria to so that this task is moved to later
                streamTask.adjustSchedulingCriteria();
                //put the task back into the queue
                ingestTaskQueue.offer(streamTask);
                // continue picking the next task
                continue;
            } catch (DBPoolConnectionLimitException cle) {
                logger.warn("scheduleLoop() - connection limit:{}, {}", cle.getMessage(), streamTask.getStream().getId());
                //Connection limit has reached, do not schedule anymore tasks at this time
                ingestTaskQueue.offer(streamTask);
                //break out of this loop and schedule in the next interval
                break;
            } catch (Exception e) {
                //This exception happens when a connection could not be opened
                logger.error("scheduleLoop() - connection error: {}", e);
                //put the task back into the queue
                ingestTaskQueue.offer(streamTask);
                //No need to continue, coz a connection could not be acquired at this time
                break;
            }

            logger.trace("scheduleLoop() - connection acquired: {}", connection);
            try {
                // Set the status of the task to running, if the status was set to terminate
                // before the task began running then handle the exception and do not start the
                // task
                streamTask.setTaskStatus(IngestTaskStatus.RUNNING);
            } catch (InvalidStateException e) {
                // handle connection and handle task
                logger.trace("Task is not in READY state, stream {} , {}", streamTask.getStream().getId(), e);
                // release the acquired connection back to the pool
                connectionPool.release(streamTask.getStream(), connection);
                // we can continue to pick the next task
                continue;
            }

            final Connection dbConnection = connection;
            taskExecutor.submit(() -> {
                this.work(streamTask, dbConnection);
            });
        }
    }

    void init() {
        this.stop = false;
        this.taskMap = new ConcurrentHashMap<>();
        // Monitor the size of the TaskQueue with a Gauge
        this.ingestTaskQueue = meterRegistry.gauge("ingest.task.queue.size", Tags.empty(), 
                new TaskQueue(), TaskQueue::size);
        this.taskExecutor = Executors.newFixedThreadPool(maxThreadPoolSize);
        this.schedule = Executors.newSingleThreadScheduledExecutor();
        this.ingestTaskQueue.init();
        logger.info("Scheduler initialization, maxThreadPoolSize: {}", maxThreadPoolSize);
    }

    @Override
    public void startUp() {
        logger.info("startup() - starting up ingest scheduler");
        Runnable scheduleLoop = () -> {
            executeIngestTasks();
        };
        schedule.scheduleWithFixedDelay(scheduleLoop, initialDelayMs, schedulingIntervalMs,
                TimeUnit.MILLISECONDS);
    }
    
   /**
    * The size of the thread pool must be same as size of the connection pool. If
     * thread pool size is larger, additional threads will simply wait for a
     * connection to be available
    * @param connectionPool
    * @param poolSize
    */
    public DatabaseIngestSchedulerImpl(DBConnectionPool connectionPool, int poolSize, MeterRegistry meterRegistry) {
        this.connectionPool = connectionPool;
        this.maxThreadPoolSize = poolSize;
        this.initialDelayMs = DEFAULT_INITIAL_DELAY_MS;
        this.schedulingIntervalMs = DEFAULT_SCHEDULING_INTERVAL_MS;
        this.meterRegistry = meterRegistry;
        init();
    }

    public DatabaseIngestSchedulerImpl(DBConnectionPool connectionPool, MeterRegistry meterRegistry, Environment env) {
        this.connectionPool = connectionPool;
        this.meterRegistry = meterRegistry;
        this.maxThreadPoolSize = Integer.parseInt(env.getProperty("site-coordinator.stream.db.maxConnectionsToPoolCount", "20"));
        this.schedulingIntervalMs = Long.parseLong(env.getProperty("site-coordinator.stream.db.schedulingIntervalMs", "500"));
        this.initialDelayMs = Long.parseLong(env.getProperty("site-coordinator.stream.db.initialDelayMs", "1000"));
        init();
    }
    
    /**
     * the unit of work that will be done by each thread in the thread pool. After task execution 
     * release connection is called to release the connection back to the Connection pool
     * thread pool.
     * 
     * @param ingestTask
     * @param connection
     * @return
     */
    private void work(final IngestTask ingestTask, final Connection connection) {
        try {
            logger.debug("work() - begin execution, streamId: {}", ingestTask.getStream().getId());

            //This call does the actual work
            ingestTask.execute(connection);

            logger.debug("work() - end execution, streamId: {}", ingestTask.getStream().getId());
        } catch (Throwable t) {
            logger.error("Error in work for stream: {}:{}", ingestTask.getStream().getId(), t);
        } finally {
            //Release the resource back into the pool
            connectionPool.release(ingestTask.getStream(), connection);
        }

        if (ingestTask.isTerminated()) {
             //There was a stop while task was running, so do not put back into the queue or
             //map, simply return
            logger.info("Ingest Task terminated for streamId:{}", ingestTask.getStream().getId());
            return;
        }

        // Adjust the scheduling criteria for this task for consecutive run
        ingestTask.adjustSchedulingCriteria();

         //New ready signals while task was running, add back into the readyQueue
        ingestTask.processPendingReadySignals(st -> ingestTaskQueue.offer(st));
    }

    @Override
    public void submit(IngestTask ingestTask) throws IngestSchedulerException {
        if (ingestTask == null) {
            throw new IllegalArgumentException("null streamTask");
        }
        try {
            ingestTask.setTaskStatus(IngestTaskStatus.WAITING);
        } catch (InvalidStateException e) {
            logger.error("Cannot submit task, Task status invalid, streamId: {}, error: {}", ingestTask.getStream().getId(), e);
            throw new IngestSchedulerException("Cannot submit task", e);
        }
        logger.debug("submit() - stream streamId:{}, ingestTaskStatus: {}", ingestTask.getStream().getId(), ingestTask.getIngestTaskStatus());
        taskMap.put(ingestTask.getStream().getId(), ingestTask);
    }

    @Override
    public void signalReady(String streamId) {
        logger.debug("signalReady - updating status to ready for streamId: {}", streamId);
        if (streamId == null) {
            throw new IllegalArgumentException("Streamid is null");
        }
        IngestTask ingestTask = taskMap.get(streamId);
        if (ingestTask==null) {
           throw new IllegalStateException("Task not available for streamId:" + streamId);
        }
        boolean updated = ingestTask.setTaskStatus(IngestTaskStatus.READY);
        if (updated) {
            ingestTask.adjustSchedulingCriteria();
            ingestTaskQueue.offer(ingestTask);
            logger.debug("Task added to queue:{}, {}", ingestTask.getStream().getId(), ingestTask.getIngestTaskStatus());
        }
    }

    @Override
    public void signalTerminate(String streamId) {
        logger.debug("Updating status to terminate for streamId: {}", streamId);
        if (streamId == null) {
            throw new IllegalArgumentException("Streamid is null");
        }
        IngestTask ingestTask = taskMap.remove(streamId);
        if (ingestTask != null) {
            ingestTask.setTaskStatus(IngestTaskStatus.TERMINATE);
        }
    }

    /**
     * Moves a task from READY -> BLOCKED
     * or from WAITING -> BLOCKED
     * all other transitions are invalid and throws an InvalidStateException
     * @param streamId
     */
    @Override
    public void block(String streamId) {
        logger.debug("Updating status to BLOCKED for streamId: {}", streamId);
        if (streamId == null) {
            throw new IllegalArgumentException("Streamid is null");
        }
        IngestTask ingestTask = taskMap.get(streamId);
        if (ingestTask==null) {
            throw new IllegalStateException("Task not available for streamId:" + streamId);
        }
        ingestTask.setTaskStatus(IngestTaskStatus.BLOCKED);
    }

    @Override
    public void waitForBlock(String streamId) {
        logger.debug("waitForBlock(). Updating status to BLOCKED for streamId: {}", streamId);
        if (streamId == null) {
            throw new IllegalArgumentException("StreamId is null");
        }
        IngestTask ingestTask = taskMap.get(streamId);
        if (ingestTask==null) {
            throw new IllegalStateException("Task not available for streamId:" + streamId);
        }

        // what's happening here: we are trying to `block` but if we are `running` - we can't, so we wait for ongoing `run` to finish
        for (int i = 0; i < MAX_RETRIES_WHEN_BLOCKING; i++) {
            try {
                ingestTask.setTaskStatus(IngestTaskStatus.BLOCKED);
                return;
            } catch (InvalidStateException ise) {
                if (ingestTask.getIngestTaskStatus() == IngestTaskStatus.RUNNING) {
                    logger.debug("waitForBlock(). waiting for insert.select to finish, retry # {}", i+1);
                    waitAsecond();
                } else {
                    logger.error("waitForBlock(). Failed to update status to BLOCKED for {}, current status: {}", streamId, ingestTask.getIngestTaskStatus().name());
                    throw ise;
                }
            }
        }
        logger.error("waitForBlock(). Failed to update status to BLOCKED for streamId: {}", streamId);
        throw new InvalidStateException("Failed to BLOCK stream");
    }

    private void waitAsecond() {
        try {
            Thread.sleep(ONE_SECONDS_MS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    /**
     * Moves a task from BLOCKED -> WAITING
     * The only valid transitions for a BLOCKED task is WAITING/TERMINATE
     * @param streamId
     */
    @Override
    public void unblock(String streamId) {
        logger.debug("Updating status to WAITING for streamId: {}", streamId);
        if (streamId == null) {
            throw new IllegalArgumentException("Streamid is null");
        }
        IngestTask ingestTask = taskMap.get(streamId);
        if (ingestTask==null) {
            throw new IllegalStateException("Task not available for streamId:" + streamId);
        }
        if(ingestTask.getIngestTaskStatus() != IngestTaskStatus.BLOCKED) {
            throw new InvalidStateException("Invalid task state, task is not blocked, task state:" + ingestTask.getIngestTaskStatus());
        }
        ingestTask.setTaskStatus(IngestTaskStatus.WAITING);
    }

    @Override
    public void shutDown() {
        stop = true;
        schedule.shutdown();
        ingestTaskQueue.destroy();
    }
}
