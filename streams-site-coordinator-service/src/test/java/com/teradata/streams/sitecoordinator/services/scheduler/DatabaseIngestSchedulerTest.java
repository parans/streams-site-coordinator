package com.teradata.streams.sitecoordinator.services.scheduler;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.mock;

import java.sql.Connection;
import java.util.Collections;
import java.util.LinkedList;
import java.util.List;
import java.util.stream.IntStream;

import com.teradata.streams.sitecoordinator.ancillary.RecordBatchTunerService;
import com.teradata.streams.sitecoordinator.dto.stream.TeradataConnectionConfDTO;
import com.teradata.streams.sitecoordinator.exceptions.DBPoolConnectionLimitException;
import com.teradata.streams.sitecoordinator.exceptions.InvalidStateException;
import com.teradata.streams.sitecoordinator.services.StreamManager;
import com.teradata.streams.sitecoordinator.services.impl.NoopCoordinatorManagerService;
import io.micrometer.core.instrument.MeterRegistry;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import com.teradata.streams.sitecoordinator.exceptions.IngestSchedulerException;
import com.teradata.streams.sitecoordinator.models.Stream;
import com.teradata.streams.sitecoordinator.models.StreamResource;
import com.teradata.streams.sitecoordinator.services.DBConnectionPool;

public class DatabaseIngestSchedulerTest {

    DatabaseIngestSchedulerImpl dbis;

    LinkedList<String> data;
    
    MeterRegistry meterRegistry = mock(MeterRegistry.class);

    StreamManager streamManager = mock(StreamManager.class);

    RecordBatchTunerService recordBatchTunerService = mock(RecordBatchTunerService.class);

    class DefaultTestStreamTask extends DefaultIngestTask {

        String sid;

        public DefaultTestStreamTask(Stream stream, long periodInMs) {
            super(stream, periodInMs, streamManager, new NoopCoordinatorManagerService(), recordBatchTunerService);
            sid = stream.getId();
        }

        @Override
        public void execute(Connection connection) {
            try {
                Thread.sleep(3000L);
                System.out.println("Processing stream:" + sid);
                data.add(sid);
            } catch (InterruptedException e) {
                // TODO Auto-generated catch block
                e.printStackTrace();
            } finally {
                taskStatus.set(IngestTaskStatus.WAITING);
            }
        }
    }

    public DatabaseIngestSchedulerTest() {
        Mockito.when(meterRegistry.gauge(Mockito.eq("ingest.task.queue.size"), 
                Mockito.any(), Mockito.any(), Mockito.any()))
                .thenReturn(new TaskQueue());
        
        dbis = new DatabaseIngestSchedulerImpl(new DBConnectionPool() {
            int cap = 3;
            int size = 3;
            Connection connection = mock(Connection.class);

            @Override
            public Connection getJDBCConnection(Stream stream) throws Exception {
                if (size == 0)
                    throw new DBPoolConnectionLimitException("No more connections");
                size--;
                return connection;
            }

            @Override
            public void release(Stream stream, Connection connection) {
                // TODO Auto-generated method stub
                if (size == cap)
                    return;
                size++;
            }

            @Override
            public Connection getFreshJDBCConnection(String streamId, TeradataConnectionConfDTO teradataConnectionConfDTO) throws Exception {
                return null;
            }
        }, 3, meterRegistry);
        data = new LinkedList<>();
        dbis.startUp();
    }

    @Test
    public void testDataIngestScheduler() throws InterruptedException {
        IntStream.range(0, 5).forEach(i -> {
            StreamResource sr = new StreamResource();
            sr.setId("stream" + i);
            IngestTask st = new DefaultTestStreamTask(sr, 3000L);
            try {
                dbis.submit(st);
            } catch (IngestSchedulerException e1) {
                // TODO Auto-generated catch block
                e1.printStackTrace();
            }
            try {
                Thread.sleep(500L);
            } catch (InterruptedException e) {
                e.printStackTrace();
            }
        });

        IntStream.range(0, 5).forEach(i -> {
            dbis.signalReady("stream" + i);
        });

        Thread.sleep(15000);

        IntStream.range(0, 5).forEach(i -> {
            dbis.signalTerminate("stream" + i);
        });

        dbis.shutDown();
        Collections.sort(data);
        IntStream.range(0, 5).forEach(i -> {
            assertEquals("stream" + i, data.get(i));
        });
    }
    
    @Test
    public void testDataIngestSchedulerRandomOder() throws InterruptedException {
        IntStream.range(0, 5).forEach(i -> {
            StreamResource sr = new StreamResource();
            sr.setId("stream" + i);
            IngestTask st = new DefaultTestStreamTask(sr, 3000L);
            try {
                dbis.submit(st);
            } catch (IngestSchedulerException e1) {
                // TODO Auto-generated catch block
                e1.printStackTrace();
            }
            try {
                Thread.sleep(500L);
            } catch (InterruptedException e) {
                e.printStackTrace();
            }
        });

        IntStream.range(0, 10).forEach(i -> {
            dbis.signalReady("stream" + i%5);
        });

        Thread.sleep(5000);
        
        IntStream.range(0, 10).forEach(i -> {
            dbis.signalReady("stream" + i%5);
        });
        
        Thread.sleep(10000);

        IntStream.range(0, 5).forEach(i -> {
            dbis.signalTerminate("stream" + i);
        });

        dbis.shutDown();
        Collections.sort(data);
        assertTrue(data.size() > 5);
    }

    @Test
    public void testTerminateWhileTaskIsRunning() throws InterruptedException, IngestSchedulerException {
        StreamResource stream = new StreamResource();
        stream.setId("stream4");
        IngestTask t = new DefaultTestStreamTask(stream, 500L);
        dbis.submit(t);
        IntStream.range(0, 4).forEach(i -> {
            StreamResource sr = new StreamResource();
            sr.setId("stream" + i);
            IngestTask st = new DefaultTestStreamTask(sr, 500L);
            try {
                dbis.submit(st);
            } catch (IngestSchedulerException e1) {
                // TODO Auto-generated catch block
                e1.printStackTrace();
            }
            try {
                Thread.sleep(500L);
            } catch (InterruptedException e) {
                e.printStackTrace();
            }
        });

        IntStream.range(0, 10).forEach(i -> {
            dbis.signalReady("stream" + i%5);
        });

        t.setTaskStatus(IngestTask.IngestTaskStatus.WAITING);

        Thread.sleep(4000);

        IntStream.range(0, 5).forEach(i -> {
            dbis.signalTerminate("stream" + i);
        });

        Thread.sleep(5000);
        dbis.shutDown();
        Collections.sort(data);
        assertTrue(data.size() == 4);
    }

    @Test
    public void testQueueSnapShot() throws InterruptedException, IngestSchedulerException {
        TaskQueue taskQueue = new TaskQueue();
        taskQueue.init();
        String str = taskQueue.snapshotQueue();
        System.out.println(str);
        IntStream.range(0, 5).forEach(i -> {
            StreamResource sr = new StreamResource();
            sr.setId("stream" + i);
            IngestTask st = new DefaultTestStreamTask(sr, 500L);
            taskQueue.offer(st);
        });

        str = taskQueue.snapshotQueue();
        System.out.println(str);
        assertTrue(taskQueue.size() == 5);
        taskQueue.destroy();
    }

    @Test
    public void testSporadicTaskArrival() throws InterruptedException {
        Mockito.when(meterRegistry.gauge(Mockito.eq("ingest.task.queue.size"),
                Mockito.any(), Mockito.any(), Mockito.any()))
                .thenReturn(new TaskQueue());

        DatabaseIngestSchedulerImpl dupSched = new DatabaseIngestSchedulerImpl(new DBConnectionPool() {
            int cap = 5;
            int size = 5;
            Connection connection = mock(Connection.class);

            @Override
            public Connection getJDBCConnection(Stream stream) throws Exception {
                if (size == 0)
                    throw new DBPoolConnectionLimitException("No more connections");
                size--;
                return connection;
            }

            @Override
            public void release(Stream stream, Connection connection) {
                // TODO Auto-generated method stub
                if (size == cap)
                    return;
                size++;
            }

            @Override
            public Connection getFreshJDBCConnection(String streamId, TeradataConnectionConfDTO teradataConnectionConfDTO) throws Exception {
                return null;
            }
        }, 5, meterRegistry);
        dupSched.startUp();

        IntStream.range(0, 10).forEach(i -> {
            StreamResource sr = new StreamResource();
            sr.setId("stream" + i);
            IngestTask st = new DefaultTestStreamTask(sr, 500L);
            try {
                dupSched.submit(st);
            } catch (IngestSchedulerException e1) {
                // TODO Auto-generated catch block
                e1.printStackTrace();
            }
            try {
                Thread.sleep(500L);
            } catch (InterruptedException e) {
                e.printStackTrace();
            }
        });

        Thread.sleep(5000);

        IntStream.range(0, 5).forEach(i -> {
            dupSched.signalReady("stream" + i);
        });

        Thread.sleep(100);
        IntStream.range(5, 10).forEach(i -> {
            dupSched.signalReady("stream" + i);
        });

        Thread.sleep(7000L);
        dupSched.shutDown();

        assertTrue(data.size() == 10);
        assertTrue(data.indexOf("stream0") < data.indexOf("stream5"));
    }

    @Test
    public void testIngestTaskStateTransitions() {
        List<IngestTask> tasks = new LinkedList<>();
        IntStream.range(0, 5).forEach(i -> {
            StreamResource sr = new StreamResource();
            sr.setId("stream" + i);
            IngestTask st = new DefaultTestStreamTask(sr, 3000L);
            tasks.add(st);
            try {
                dbis.submit(st);
            } catch (IngestSchedulerException e1) {
                // TODO Auto-generated catch block
                e1.printStackTrace();
            }
            try {
                Thread.sleep(500L);
            } catch (InterruptedException e) {
                e.printStackTrace();
            }
        });

        IntStream.range(0, 5).forEach(i -> {
            dbis.block("stream" + i);
            assertEquals(tasks.get(i).getIngestTaskStatus(), IngestTask.IngestTaskStatus.BLOCKED);
        });

        IntStream.range(0, 5).forEach(i -> {
            dbis.unblock("stream" + i);
            assertEquals(tasks.get(i).getIngestTaskStatus(), IngestTask.IngestTaskStatus.WAITING);
        });

        // testing waitForBlock
        assertThrows(IllegalArgumentException.class, () -> dbis.waitForBlock(null));
        assertThrows(IllegalStateException.class, () -> dbis.waitForBlock("non.existing"));

        IntStream.range(0, 5).forEach(i -> {
            dbis.waitForBlock("stream" + i);
            dbis.unblock("stream" + i);
            assertEquals(tasks.get(i).getIngestTaskStatus(), IngestTask.IngestTaskStatus.WAITING);
        });

        IntStream.range(0, 5).forEach(i -> {
            dbis.block("stream" + i);
            assertThrows(InvalidStateException.class, () -> dbis.signalReady("stream" + i));
        });

        IntStream.range(0, 5).forEach(i -> {
            dbis.signalTerminate("stream" + i);
        });
    }
}
