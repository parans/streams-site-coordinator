package com.teradata.streams.sitecoordinator.models;

import com.teradata.streams.sitecoordinator.dto.stream.QGTransferRequestDTO;
import com.teradata.streams.sitecoordinator.dto.worker.IngestTransferTaskDTO;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class IngestWorkerActionTests {

    @Test
    public void testIngestWorkerTransferInstance() {
        QGTransferRequestDTO dto = new QGTransferRequestDTO();
        dto.setStreamId("streamId");
        dto.setQueryId("haha");
        dto.setErrorRecords(false);
        dto.setInitiatorColumns("{columns}");
        IngestWorkerAction action = IngestWorkerAction.from(dto, "workerid", 100);
        assertTrue(action instanceof IngestWorkerTransferAction);
    }

    @Test
    public void testIngestWorkerErrorTransferInstance() {
        QGTransferRequestDTO dto = new QGTransferRequestDTO();
        dto.setStreamId("streamId");
        dto.setQueryId("haha");
        dto.setErrorRecords(true);
        dto.setInitiatorColumns("{columns}");
        IngestWorkerTransferErrorAction action = (IngestWorkerTransferErrorAction)IngestWorkerAction.from(dto, "workerid", 100);
        IngestTransferTaskDTO ttdto = action.getIngestTransferTaskDTO();
        action.setIngestTransferTaskDTO(ttdto);
        assertEquals("haha", action.getIngestTransferTaskDTO().getQueryId());
    }
}
