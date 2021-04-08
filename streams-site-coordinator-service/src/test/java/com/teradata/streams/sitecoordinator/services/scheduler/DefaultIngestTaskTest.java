package com.teradata.streams.sitecoordinator.services.scheduler;

import static org.junit.jupiter.api.Assertions.*;

import java.util.stream.IntStream;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import com.teradata.streams.sitecoordinator.exceptions.InvalidStateException;
import com.teradata.streams.sitecoordinator.models.Stream;
import com.teradata.streams.sitecoordinator.services.DataIngestQueryManager;
import com.teradata.streams.sitecoordinator.services.scheduler.IngestTask.IngestTaskStatus;

class DefaultIngestTaskTest {

    DataIngestQueryManager dqm ;
    Stream stream;
    IngestTask ingestTask;
    
    @BeforeEach
    void setup() {
        dqm = Mockito.mock(DataIngestQueryManager.class);
        stream = Mockito.mock(Stream.class);
        ingestTask = new DefaultIngestTask(dqm, stream);
    }
    
    @Test
    void testIngestTaskParams() {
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
    void testIngestTaskError() {
        ingestTask = new DefaultIngestTask(dqm, stream);
        assertThrows(InvalidStateException.class, () -> ingestTask.setTaskStatus(IngestTaskStatus.RUNNING));
    }
}
