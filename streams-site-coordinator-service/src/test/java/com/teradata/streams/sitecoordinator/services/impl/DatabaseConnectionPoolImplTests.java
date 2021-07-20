package com.teradata.streams.sitecoordinator.services.impl;

import com.teradata.streams.sitecoordinator.ApplicationLauncher;
import com.teradata.streams.sitecoordinator.dto.stream.TeradataConnectionConfDTO;
import com.teradata.streams.sitecoordinator.exceptions.DBPoolConnectionLimitException;
import com.teradata.streams.sitecoordinator.exceptions.IngestSchedulerException;
import com.teradata.streams.sitecoordinator.exceptions.InvalidConnectionStateException;
import com.teradata.streams.sitecoordinator.models.Stream;
import com.teradata.streams.sitecoordinator.models.StreamResource;
import com.teradata.streams.sitecoordinator.services.DatabaseIngestScheduler;
import com.teradata.streams.sitecoordinator.services.StreamManager;
import com.teradata.streams.sitecoordinator.services.scheduler.DatabaseIngestSchedulerImpl;
import com.teradata.streams.sitecoordinator.services.scheduler.DefaultIngestTask;
import com.teradata.streams.sitecoordinator.services.scheduler.TaskQueue;
import com.teradata.streams.sitecoordinator.utils.MockModels;
import io.micrometer.core.instrument.MeterRegistry;
import org.apache.commons.lang3.tuple.Pair;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.ActiveProfiles;

import java.io.IOException;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.LinkedList;
import java.util.List;
import java.util.stream.IntStream;

import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.*;

@ActiveProfiles("test")
@SpringBootTest(classes = ApplicationLauncher.class)
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_EACH_TEST_METHOD)
public class DatabaseConnectionPoolImplTests {

    @Autowired
    DatabaseConnectionPoolImpl dbConnectionPool;

    DatabaseConnectionPoolImpl spyDbConnectionPool;

    LinkedList<String> data = new LinkedList<>();

    StreamManager streamManager = mock(StreamManager.class);

    MeterRegistry meterRegistry = mock(MeterRegistry.class);

    @BeforeEach
    public void setUp() {
        spyDbConnectionPool = spy(dbConnectionPool);
    }

    class DefaultTestStreamTask extends DefaultIngestTask {

        String sid;

        public DefaultTestStreamTask(Stream stream, long periodInMs) {
            super(stream, periodInMs, streamManager, new NoopCoordinatorManagerService());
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
            }
        }
    }

    @Test
    public void testGetJdbcConnectionUptoLimit() throws SQLException, IOException, DBPoolConnectionLimitException, InvalidConnectionStateException {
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
    public void testGetJdbcConnectionReleaseConnection() throws SQLException, IOException, DBPoolConnectionLimitException, InvalidConnectionStateException {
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
}
