package com.teradata.streams.sitecoordinator.services.scheduler;

import static org.junit.jupiter.api.Assertions.*;

import java.io.IOException;
import java.util.stream.IntStream;

import com.teradata.streams.sitecoordinator.utils.MockModels;
import org.junit.Ignore;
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
@SpringBootTest(classes = ApplicationLauncher.class, properties = { "site-coordinator.stream.orchestrator.platform=dummy" })
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_EACH_TEST_METHOD)
public class DefaultIngestTaskTest {

    DataIngestQueryManager dqm ;
    Stream stream;
    IngestTask ingestTask;
    
    @BeforeEach
    void setup() {
        dqm = Mockito.mock(DataIngestQueryManager.class);
        stream = Mockito.mock(Stream.class);
        ingestTask = new DefaultIngestTask(stream);
    }
    
    @Test
    public void testIngestTaskParams() {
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
        ingestTask = new DefaultIngestTask(stream);
        assertThrows(InvalidStateException.class, () -> ingestTask.setTaskStatus(IngestTaskStatus.RUNNING));
    }

    @Test
    public void testIngestTaskExecute() throws IOException {
        stream = MockModels.getInstance().getStreamWithPlan();
        stream.getStreamStatus().getReadyForIngestRecordCount().addAndGet(10);
        stream.getStreamStatus().getReadyForIngestErrorRecordCount().addAndGet(10);
        ingestTask = new DefaultIngestTask(stream);
        ingestTask.execute(null);
        assertThrows(InvalidStateException.class, () -> ingestTask.setTaskStatus(IngestTaskStatus.RUNNING));
    }

    @Test
    public void testIngestTaskExecuteFlip() throws IOException {
        stream = MockModels.getInstance().getStreamWithPlan();
        stream.getStreamStatus().getReadyForIngestRecordCount().addAndGet(0);
        stream.getStreamStatus().getReadyForIngestErrorRecordCount().addAndGet(10);
        ingestTask = new DefaultIngestTask(stream);
        ingestTask.execute(null);
        assertThrows(InvalidStateException.class, () -> ingestTask.setTaskStatus(IngestTaskStatus.RUNNING));
    }

    @Test
    public void testIngestTaskExecuteFlipError() throws IOException {
        stream = MockModels.getInstance().getStreamWithPlan();
        stream.getStreamStatus().getReadyForIngestRecordCount().addAndGet(10);
        stream.getStreamStatus().getReadyForIngestErrorRecordCount().addAndGet(0);
        ingestTask = new DefaultIngestTask(stream);
        ingestTask.execute(null);
        assertThrows(InvalidStateException.class, () -> ingestTask.setTaskStatus(IngestTaskStatus.RUNNING));
    }
}
