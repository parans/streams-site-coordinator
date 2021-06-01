package com.teradata.streams.sitecoordinator.services.scheduler;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

import java.io.IOException;
import java.sql.Connection;
import java.util.HashMap;
import java.util.LinkedList;
import java.util.List;
import java.util.Map;
import java.util.stream.IntStream;

import com.teradata.streams.sitecoordinator.exceptions.CoordinatorManagerException;
import com.teradata.streams.sitecoordinator.exceptions.StreamRuntimeError;
import com.teradata.streams.sitecoordinator.services.CoordinatorManagerService;
import com.teradata.streams.sitecoordinator.services.StreamManager;
import com.teradata.streams.sitecoordinator.services.impl.DataIngestQueryManagerImpl;
import com.teradata.streams.sitecoordinator.services.impl.ErrorIngestQueryManagerImpl;
import com.teradata.streams.sitecoordinator.services.impl.NoopCoordinatorManagerService;
import com.teradata.streams.sitecoordinator.utils.MockModels;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.runner.RunWith;
import org.mockito.Mockito;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.junit4.SpringJUnit4ClassRunner;

import com.teradata.streams.sitecoordinator.ApplicationLauncher;
import com.teradata.streams.sitecoordinator.exceptions.InvalidStateException;
import com.teradata.streams.sitecoordinator.models.Stream;
import com.teradata.streams.sitecoordinator.services.DataIngestQueryManager;
import com.teradata.streams.sitecoordinator.services.scheduler.IngestTask.IngestTaskStatus;

@ActiveProfiles("test")
@RunWith(SpringJUnit4ClassRunner.class)
@SpringBootTest(classes = ApplicationLauncher.class, properties = { "site-coordinator.stream.orchestrator.platform=vra" })
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_EACH_TEST_METHOD)
public class DefaultIngestTaskTest {

    DataIngestQueryManager dqm ;
    Stream stream;
    DefaultIngestTask ingestTask;
    CoordinatorManagerService coordinatorManagerService;
    StreamManager streamManager;

    private class MockIngestTask extends DefaultIngestTask {

        public MockIngestTask(Stream stream, StreamManager streamManager, CoordinatorManagerService coordinatorManagerService) {
            super(stream, streamManager, coordinatorManagerService);
        }

        protected List<DataIngestQueryManager> queryManagers(Stream stream) {
            List<DataIngestQueryManager> qml = new LinkedList<>();
            qml.add(mock(DataIngestQueryManagerImpl.class));
            if(stream.getStreamStatus().getReadyForIngestErrorRecordCount().get() > 0)
                qml.add(mock(ErrorIngestQueryManagerImpl.class));
            return qml;
        }
    }

    @BeforeEach
    void setup() {
        dqm = mock(DataIngestQueryManager.class);
        stream = mock(Stream.class);
        coordinatorManagerService = new NoopCoordinatorManagerService();
        streamManager = mock(StreamManager.class);
    }
    
    @Test
    public void testIngestTaskParams() {
        ingestTask = new DefaultIngestTask(stream, streamManager, coordinatorManagerService);
        assertEquals(IngestTaskStatus.WAITING, ingestTask.getIngestTaskStatus());
        
        ingestTask.adjustSchedulingCriteria();
        assertTrue(ingestTask.schedulingCriteria()>=(System.currentTimeMillis() + 10000));
        
        ingestTask.setTaskStatus(IngestTaskStatus.READY);
        assertEquals(IngestTaskStatus.READY, ingestTask.getIngestTaskStatus());
        
        ingestTask.setTaskStatus(IngestTaskStatus.RUNNING);
        assertEquals(IngestTaskStatus.RUNNING, ingestTask.getIngestTaskStatus());
        
        IntStream.range(0, 5).forEach(i -> {
            ingestTask.setTaskStatus(IngestTaskStatus.READY);
        });
        assertEquals(IngestTaskStatus.RUNNING, ingestTask.getIngestTaskStatus());
        assertEquals(5, ingestTask.readySignalCount());
        
        IntStream.range(0, 5).forEach(i -> {
            ingestTask.setTaskStatus(IngestTaskStatus.TERMINATE);
        });
        assertTrue(ingestTask.isTerminated());
        
        ingestTask.setTaskStatus(IngestTaskStatus.WAITING);
        assertEquals(IngestTaskStatus.WAITING, ingestTask.getIngestTaskStatus());
        
        IntStream.range(0, 5).forEach(i -> {
            ingestTask.setTaskStatus(IngestTaskStatus.TERMINATE);
        });
        assertEquals(IngestTaskStatus.TERMINATE, ingestTask.getIngestTaskStatus());
    }
    
    @Test
    public void testIngestTaskError() {
        ingestTask = new DefaultIngestTask(stream, streamManager, coordinatorManagerService);
        assertThrows(InvalidStateException.class, () -> ingestTask.setTaskStatus(IngestTaskStatus.RUNNING));
    }

    @Test
    public void testIngestTaskExecute() throws IOException {
        stream = MockModels.getInstance().getStreamWithPlan();
        stream.getStreamStatus().getReadyForIngestRecordCount().addAndGet(10);
        stream.getStreamStatus().getReadyForIngestErrorRecordCount().addAndGet(10);
        stream.getStreamStatus().updateOffset("0", "0");
        stream.getStreamStatus().updateOffset("1", "0");
        ingestTask = new DefaultIngestTask(stream, streamManager, coordinatorManagerService);
        ingestTask.execute(null);
        assertThrows(InvalidStateException.class, () -> ingestTask.setTaskStatus(IngestTaskStatus.RUNNING));
    }

    @Test
    public void testIngestTaskExecuteFlip() throws IOException {
        stream = MockModels.getInstance().getStreamWithPlan();
        stream.getStreamStatus().getReadyForIngestRecordCount().addAndGet(0);
        stream.getStreamStatus().getReadyForIngestErrorRecordCount().addAndGet(10);
        stream.getStreamStatus().updateOffset("0", "0");
        stream.getStreamStatus().updateOffset("1", "0");
        ingestTask = new DefaultIngestTask(stream, streamManager, coordinatorManagerService);
        ingestTask.execute(null);
        assertThrows(InvalidStateException.class, () -> ingestTask.setTaskStatus(IngestTaskStatus.RUNNING));
    }

    @Test
    public void testIngestTaskExecuteFlipError() throws IOException {
        stream = MockModels.getInstance().getStreamWithPlan();
        stream.getStreamStatus().getReadyForIngestRecordCount().addAndGet(10);
        stream.getStreamStatus().getReadyForIngestErrorRecordCount().addAndGet(0);
        stream.getStreamStatus().updateOffset("0", "0");
        stream.getStreamStatus().updateOffset("1", "0");
        ingestTask = new DefaultIngestTask(stream, streamManager, coordinatorManagerService);
        ingestTask.execute(null);
        assertThrows(InvalidStateException.class, () -> ingestTask.setTaskStatus(IngestTaskStatus.RUNNING));
    }

    @Test
    public void testReconcileOffsets() throws IOException {
        stream = MockModels.getInstance().getStreamWithPlan();
        stream.getStreamStatus().getReadyForIngestRecordCount().addAndGet(10);
        stream.getStreamStatus().getReadyForIngestErrorRecordCount().addAndGet(3);
        stream.getStreamStatus().updateOffset("0", "0");
        stream.getStreamStatus().updateOffset("1", "0");

        ingestTask = new DefaultIngestTask(stream, streamManager, coordinatorManagerService);
        List<Map<String, String>> offsetList = new LinkedList<>();
        Map<String, String> dataOffsets = new HashMap<>();
        dataOffsets.put("0", "21");
        dataOffsets.put("1", "50");

        Map<String, String> errorOffsets = new HashMap<>();
        errorOffsets.put("0", "2");
        errorOffsets.put("1", "0");

        offsetList.add(dataOffsets);
        offsetList.add(errorOffsets);


        Map<String, String> reportedOffsets = ingestTask.reconcileOffsets(offsetList);
        assertEquals("2", reportedOffsets.get("0"));
        assertEquals("0", reportedOffsets.get("1"));
    }

    @Test
    public void testReconcileDataOffsets() throws IOException {
        stream = MockModels.getInstance().getStreamWithPlan();
        stream.getStreamStatus().getReadyForIngestRecordCount().addAndGet(10);
        stream.getStreamStatus().getReadyForIngestErrorRecordCount().addAndGet(3);
        stream.getStreamStatus().updateOffset("0", "0");
        stream.getStreamStatus().updateOffset("1", "0");

        ingestTask = new DefaultIngestTask(stream, streamManager, coordinatorManagerService);
        List<Map<String, String>> offsetList = new LinkedList<>();
        Map<String, String> dataOffsets = new HashMap<>();
        dataOffsets.put("0", "21");
        dataOffsets.put("1", "50");

        offsetList.add(dataOffsets);

        Map<String, String> reportedOffsets = ingestTask.reconcileOffsets(offsetList);
        assertEquals("21", reportedOffsets.get("0"));
        assertEquals("50", reportedOffsets.get("1"));
    }

    @Test
    public void testReconcileDataOffsetsMismatch() throws IOException {
        stream = MockModels.getInstance().getStreamWithPlan();
        stream.getStreamStatus().getReadyForIngestRecordCount().addAndGet(10);
        stream.getStreamStatus().getReadyForIngestErrorRecordCount().addAndGet(3);
        stream.getStreamStatus().updateOffset("0", "0");
        stream.getStreamStatus().updateOffset("1", "0");

        ingestTask = new DefaultIngestTask(stream, streamManager, coordinatorManagerService);
        List<Map<String, String>> offsetList = new LinkedList<>();
        Map<String, String> dataOffsets = new HashMap<>();
        dataOffsets.put("0", "21");
        dataOffsets.put("1", "50");

        offsetList.add(dataOffsets);

        Map<String, String> reportedOffsets = ingestTask.reconcileOffsets(offsetList);
        assertEquals("21", reportedOffsets.get("0"));
        assertEquals("50", reportedOffsets.get("1"));
    }

    @Test
    public void testReconcileNoOffsets() throws IOException {
        stream = MockModels.getInstance().getStreamWithPlan();
        stream.getStreamStatus().getReadyForIngestRecordCount().addAndGet(10);
        stream.getStreamStatus().getReadyForIngestErrorRecordCount().addAndGet(3);
        stream.getStreamStatus().updateOffset("0", "0");
        stream.getStreamStatus().updateOffset("1", "0");

        ingestTask = new DefaultIngestTask(stream, streamManager, coordinatorManagerService);
        List<Map<String, String>> offsetList = new LinkedList<>();
        Map<String, String> dataOffsets = new HashMap<>();
        offsetList.add(dataOffsets);

        Map<String, String> reportedOffsets = ingestTask.reconcileOffsets(offsetList);
        assertEquals(null, reportedOffsets.get("0"));
        assertEquals(null, reportedOffsets.get("1"));
    }

    @Test
    public void testReconcileOffsetsFlow() throws IOException {
        stream = MockModels.getInstance().getStreamWithPlan();
        stream.getStreamStatus().getReadyForIngestRecordCount().addAndGet(10);
        stream.getStreamStatus().getReadyForIngestErrorRecordCount().addAndGet(3);
        stream.getStreamStatus().updateOffset("0", "10");
        stream.getStreamStatus().updateOffset("1", "50");

        ingestTask = new MockIngestTask(stream, streamManager, coordinatorManagerService);
        Connection connection = mock(Connection.class);
        ingestTask.execute(connection);
        Map<String, String> ingestedOffsets = stream.getStreamStatus().getCurrentIngestedOffsets();
        assertEquals(2, ingestedOffsets.size());
        assertEquals("10", ingestedOffsets.get("0"));
        assertEquals("50", ingestedOffsets.get("1"));
    }

    @Test
    public void testReconcileOffsetsCommitFailed() throws IOException, CoordinatorManagerException {
        stream = MockModels.getInstance().getStreamWithPlan();
        stream.getStreamStatus().getReadyForIngestRecordCount().addAndGet(10);
        stream.getStreamStatus().getReadyForIngestErrorRecordCount().addAndGet(3);
        stream.getStreamStatus().updateOffset("0", "10");
        stream.getStreamStatus().updateOffset("1", "50");

        CoordinatorManagerService cms = mock(CoordinatorManagerService.class);
        ingestTask = new MockIngestTask(stream, streamManager, cms);
        Connection connection = mock(Connection.class);
        doThrow(new CoordinatorManagerException("IOException, managementplane"))
                .when(cms).reportStreamOffsets(any(Stream.class));
        ingestTask.execute(connection);
        verify(streamManager, times(1))
                .handleStreamError(stream, StreamRuntimeError.OFFSET_COMMIT_ERROR);
    }

    @Test
    public void testReconcileOffsetsEmptyOffsetsFlow() throws IOException, CoordinatorManagerException {
        stream = MockModels.getInstance().getStreamWithPlan();
        stream.getStreamStatus().getReadyForIngestRecordCount().addAndGet(10);
        stream.getStreamStatus().getReadyForIngestErrorRecordCount().addAndGet(3);
        stream.getStreamStatus().updateOffset("0", "null");
        stream.getStreamStatus().updateOffset("1", "null");

        CoordinatorManagerService cms = mock(CoordinatorManagerService.class);
        ingestTask = new MockIngestTask(stream, streamManager, cms);
        Connection connection = mock(Connection.class);
        ingestTask.execute(connection);
        verify(streamManager, times(1))
                .handleStreamError(stream, StreamRuntimeError.UNCHECKED_ERROR);
    }

    @Test
    public void testReconcileInvalidOffsets() throws IOException {
        stream = MockModels.getInstance().getStreamWithPlan();
        stream.getStreamStatus().getReadyForIngestRecordCount().addAndGet(10);
        stream.getStreamStatus().getReadyForIngestErrorRecordCount().addAndGet(3);
        stream.getStreamStatus().updateOffset("0", "0");
        stream.getStreamStatus().updateOffset("1", "0");

        ingestTask = new DefaultIngestTask(stream, streamManager, coordinatorManagerService);
        List<Map<String, String>> offsetList = new LinkedList<>();
        Map<String, String> dataOffsets = new HashMap<>();
        dataOffsets.put("0", "21");
        dataOffsets.put("1", "50");

        Map<String, String> errorOffsets = new HashMap<>();
        errorOffsets.put("0", "2");

        offsetList.add(dataOffsets);
        offsetList.add(errorOffsets);


        Map<String, String> reportedOffsets = ingestTask.reconcileOffsets(offsetList);
        assertEquals("2", reportedOffsets.get("0"));
        assertEquals("50", reportedOffsets.get("1"));

        dataOffsets = new HashMap<>();
        dataOffsets.put("1", "50");
        dataOffsets.put("2", "5");

        errorOffsets = new HashMap<>();
        errorOffsets.put("0", "2");
        errorOffsets.put("3", "2");

        offsetList.clear();
        offsetList.add(dataOffsets);
        offsetList.add(errorOffsets);

        reportedOffsets = ingestTask.reconcileOffsets(offsetList);
        assertEquals("2", reportedOffsets.get("0"));
        assertEquals("50", reportedOffsets.get("1"));

        offsetList.clear();
        assertThrows(IllegalArgumentException.class, () -> ingestTask.reconcileOffsets(offsetList));
        assertThrows(IllegalArgumentException.class, () -> ingestTask.reconcileOffsets(null));
    }

    @Test
    public void testReconcileOffsetsNullOffsetsFlow() throws IOException, CoordinatorManagerException {
        stream = MockModels.getInstance().getStreamWithPlan();
        stream.getStreamStatus().getReadyForIngestRecordCount().addAndGet(10);
        stream.getStreamStatus().getReadyForIngestErrorRecordCount().addAndGet(0);
        stream.getStreamStatus().updateOffset("0", null);
        stream.getStreamStatus().updateOffset("1", null);

        CoordinatorManagerService cms = mock(CoordinatorManagerService.class);
        ingestTask = new MockIngestTask(stream, streamManager, cms);
        Connection connection = mock(Connection.class);
        ingestTask.execute(connection);
        Map<String, String> offsets = stream.getStreamStatus().getCurrentIngestedOffsets();
        assertNull(offsets.get("0"));
    }
}
