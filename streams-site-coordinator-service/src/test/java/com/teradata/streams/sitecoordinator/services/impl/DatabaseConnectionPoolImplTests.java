package com.teradata.streams.sitecoordinator.services.impl;

import com.teradata.streams.sitecoordinator.ApplicationLauncher;
import com.teradata.streams.sitecoordinator.ancillary.RecordBatchTunerServiceImpl;
import com.teradata.streams.sitecoordinator.dto.stream.TeradataConnectionConfDTO;
import com.teradata.streams.sitecoordinator.exceptions.DBPoolConnectionLimitException;
import com.teradata.streams.sitecoordinator.exceptions.IngestSchedulerException;
import com.teradata.streams.sitecoordinator.exceptions.InvalidConnectionStateException;
import com.teradata.streams.sitecoordinator.models.Stream;
import com.teradata.streams.sitecoordinator.models.StreamResource;

import com.teradata.streams.sitecoordinator.services.DBConnectionPool;
import com.teradata.streams.sitecoordinator.services.StreamManager;
import com.teradata.streams.sitecoordinator.services.scheduler.DatabaseIngestSchedulerImpl;
import com.teradata.streams.sitecoordinator.services.scheduler.DefaultIngestTask;
import com.teradata.streams.sitecoordinator.services.scheduler.IngestTask;
import com.teradata.streams.sitecoordinator.services.scheduler.TaskQueue;
import com.teradata.streams.sitecoordinator.utils.MockModels;
import io.micrometer.core.instrument.MeterRegistry;
import org.apache.commons.lang3.NotImplementedException;
import org.apache.commons.lang3.tuple.Pair;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Disabled;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.ActiveProfiles;

import java.io.IOException;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.Collections;
import java.util.LinkedList;
import java.util.List;
import java.util.Random;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.IntStream;

import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.*;

@ActiveProfiles("test")
@SpringBootTest(classes = ApplicationLauncher.class)
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_EACH_TEST_METHOD)
class DatabaseConnectionPoolImplTests {

    @Autowired
    DatabaseConnectionPoolImpl dbConnectionPool;

    DatabaseConnectionPoolImpl spyDbConnectionPool;

    LinkedList<String> data = new LinkedList<>();

    StreamManager streamManager = mock(StreamManager.class);

    RecordBatchTunerServiceImpl recordBatchTunerServiceImpl = mock(RecordBatchTunerServiceImpl.class);

    MeterRegistry meterRegistry = mock(MeterRegistry.class);

    @BeforeEach
    public void setUp() {
        spyDbConnectionPool = spy(dbConnectionPool);
    }

    class DefaultTestStreamTask extends DefaultIngestTask {

        String sid;

        public DefaultTestStreamTask(Stream stream, long periodInMs) {
            super(stream, periodInMs, streamManager, new NoopCoordinatorManagerService(), recordBatchTunerServiceImpl);
            sid = stream.getId();
        }

        @Override
        public void execute(Connection connection) {
            try {
                Thread.sleep(2000L);
                System.out.println("Processing stream:" + sid);
                data.add(sid);
            } catch (InterruptedException e) {
                // TODO Auto-generated catch block
                e.printStackTrace();
            }
        }
    }

    @Test
    void testGetJdbcConnectionUptoLimit() throws SQLException, IOException, DBPoolConnectionLimitException, InvalidConnectionStateException {
        Connection connection = mock(Connection.class);
        IntStream.range(0, 20).forEach(i -> {
            try {
                StreamResource stream = MockModels.getInstance().getStreamWithPlan();
                stream.setId("strm" + i);
                doReturn(connection).when(spyDbConnectionPool)
                        .getFreshJDBCConnection(anyString(), any(TeradataConnectionConfDTO.class));
                Connection conn = spyDbConnectionPool.getJDBCConnection(stream);
            } catch (SQLException throwables) {
                throwables.printStackTrace();
            } catch (InvalidConnectionStateException e) {
                e.printStackTrace();
            } catch (DBPoolConnectionLimitException e) {
                e.printStackTrace();
            } catch (IOException e) {
                e.printStackTrace();
            }
        });
        StreamResource stream = MockModels.getInstance().getStreamWithPlan();
        assertThrows(DBPoolConnectionLimitException.class, () -> spyDbConnectionPool.getJDBCConnection(stream));
    }

    @Test
    void testGetJdbcConnectionReleaseConnection() throws SQLException, IOException, DBPoolConnectionLimitException, InvalidConnectionStateException {
        Connection connection = mock(Connection.class);
        List<Pair<Stream, Connection>> queue = new LinkedList<>();
        IntStream.range(0, 20).forEach(i -> {
            try {
                StreamResource stream = MockModels.getInstance().getStreamWithPlan();
                stream.setId("strm" + i);
                doReturn(connection).when(spyDbConnectionPool)
                        .getFreshJDBCConnection(anyString(), any(TeradataConnectionConfDTO.class));
                Connection conn = spyDbConnectionPool.getJDBCConnection(stream);
                queue.add(Pair.of(stream, conn));
            } catch (SQLException throwables) {
                throwables.printStackTrace();
            } catch (InvalidConnectionStateException e) {
                e.printStackTrace();
            } catch (DBPoolConnectionLimitException e) {
                e.printStackTrace();
            } catch (IOException e) {
                e.printStackTrace();
            }
        });
        StreamResource stream = MockModels.getInstance().getStreamWithPlan();
        assertThrows(DBPoolConnectionLimitException.class, () -> spyDbConnectionPool.getJDBCConnection(stream));

        queue.forEach(pair ->
                spyDbConnectionPool.release(pair.getKey(), pair.getValue())
        );

        Connection conn = spyDbConnectionPool.getJDBCConnection(stream);
        Assertions.assertEquals(connection, conn);
    }
    
    @Test
    void testGetFreshJDBCConnectionThrowsExceptionDuringTest() {
        String streamId = "stream123";
        TeradataConnectionConfDTO dto = new TeradataConnectionConfDTO();
        dto.setExtraConnectionProperties(Collections.emptyMap());
        dto.setHost("host");
        dto.setLogmech("td2");
        
        assertThrows(SQLException.class, 
                () -> spyDbConnectionPool.getFreshJDBCConnection(streamId, dto));
    }
    
    @Test
    void testGetFreshJDBCConnectionOnlySupportstd2() {
        String streamId = "stream123";
        TeradataConnectionConfDTO dto = new TeradataConnectionConfDTO();
        dto.setExtraConnectionProperties(Collections.emptyMap());
        dto.setLogmech("ldap");
        
        assertThrows(NotImplementedException.class, 
                () -> spyDbConnectionPool.getFreshJDBCConnection(streamId, dto));
    }

    @Test
    @Disabled("Long running test to game the scheduler")
    public void testDataIngestSchedulerLongRunning() throws InterruptedException, SQLException {
        ExecutorService es = Executors.newFixedThreadPool(5);
        AtomicBoolean stop = new AtomicBoolean(false);
        Mockito.when(meterRegistry.gauge(Mockito.eq("ingest.task.queue.size"),
                Mockito.any(), Mockito.any(), Mockito.any()))
                .thenReturn(new TaskQueue());

        DatabaseIngestSchedulerImpl dbis = new DatabaseIngestSchedulerImpl(new DBConnectionPool() {
            int cap = 10;
            int size = 10;
            Connection connection = mock(Connection.class);

            @Override
            public Connection getJDBCConnection(Stream stream) throws Exception {
                if (size == 0)
                    return null;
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
        }, 10, meterRegistry);
        data = new LinkedList<>();
        dbis.startUp();

        IntStream.range(0, 10).forEach(i -> {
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

        Thread.sleep(5000);

        Runnable r1 = () -> {
            System.out.println("Starting:" + Thread.currentThread().getName());
            while(!stop.get()) {
                IntStream.range(0, 2).forEach(i -> {
                    IntStream.range(0, 3).forEach(j -> {
                        dbis.signalReady("stream" + i);
                        try {
                            Thread.sleep(500L);
                        } catch (InterruptedException e) {
                            e.printStackTrace();
                        }
                    });
                    try {
                        Thread.sleep(1000L);
                    } catch (InterruptedException e) {
                        e.printStackTrace();
                    }
                });
            }
            System.out.println("Ending:" + Thread.currentThread().getName());
        };

        Runnable r2 = () -> {
            System.out.println("Starting:" + Thread.currentThread().getName());
            while(!stop.get()) {
                IntStream.range(2, 4).forEach(i -> {
                    IntStream.range(0, 3).forEach(j -> {
                        dbis.signalReady("stream" + i);
                        try {
                            Thread.sleep(500L);
                        } catch (InterruptedException e) {
                            e.printStackTrace();
                        }
                    });
                    try {
                        Thread.sleep(1000L);
                    } catch (InterruptedException e) {
                        e.printStackTrace();
                    }
                });
            }
            System.out.println("Ending:" + Thread.currentThread().getName());
        };

        Runnable r3 = () -> {
            System.out.println("Starting:" + Thread.currentThread().getName());
            while(!stop.get()) {
                IntStream.range(4, 6).forEach(i -> {
                    IntStream.range(0, 3).forEach(j -> {
                        dbis.signalReady("stream" + i);
                        try {
                            Thread.sleep(500L);
                        } catch (InterruptedException e) {
                            e.printStackTrace();
                        }
                    });
                    try {
                        Thread.sleep(1000L);
                    } catch (InterruptedException e) {
                        e.printStackTrace();
                    }
                });
            }
            System.out.println("Ending:" + Thread.currentThread().getName());
        };

        Runnable r4 = () -> {
            System.out.println("Starting:" + Thread.currentThread().getName());
            while(!stop.get()) {
                IntStream.range(6, 8).forEach(i -> {
                    IntStream.range(0, 3).forEach(j -> {
                        dbis.signalReady("stream" + i);
                        try {
                            Thread.sleep(500L);
                        } catch (InterruptedException e) {
                            e.printStackTrace();
                        }
                    });
                    try {
                        Thread.sleep(1000L);
                    } catch (InterruptedException e) {
                        e.printStackTrace();
                    }
                });
            }
            System.out.println("Ending:" + Thread.currentThread().getName());
        };

        Runnable r5 = () -> {
            System.out.println("Starting:" + Thread.currentThread().getName());
            Random rand = new Random();
            while(!stop.get()) {
                IntStream.range(8, 10).forEach(i -> {
                    IntStream.range(0, 3).forEach(j -> {
                        dbis.signalReady("stream" + i);
                        try {
                            Thread.sleep(500L);
                        } catch (InterruptedException e) {
                            e.printStackTrace();
                        }
                    });
                    try {

                        TimeUnit.SECONDS.sleep(rand.nextInt(10) + 7);
                    } catch (InterruptedException e) {
                        e.printStackTrace();
                    }
                });
            }
            System.out.println("Ending:" + Thread.currentThread().getName());
        };

        es.submit(r1);
        es.submit(r2);
        es.submit(r3);
        es.submit(r4);
        es.submit(r5);

        TimeUnit.MINUTES.sleep(15);

        System.out.println("Done sleeping");

        IntStream.range(0, 10).forEach(i -> {
            dbis.signalTerminate("stream" + i);
        });

        Thread.sleep(3000L);
        stop.set(true);
        es.shutdown();
        dbis.shutDown();
    }
}
