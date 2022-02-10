package com.teradata.streams.sitecoordinator.models;

import com.teradata.streams.sitecoordinator.dto.stream.QGTransferRequestDTO;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;

public class IngestWorkerTransferErrorActionTests {

    @Test
    public void testIngestWorkerGetter() {
        IngestWorkerTransferErrorAction action = new IngestWorkerTransferErrorAction();
        assertEquals("transferError", action.getAction());
    }

    @Test
    public void testIngestWorkerSetter() {
        QGTransferRequestDTO dto = new QGTransferRequestDTO();
        dto.setStreamId("streamId");
        dto.setQueryId("haha");
        dto.setErrorRecords(true);
        dto.setInitiatorColumns("{columns}");
        IngestWorkerAction action = (IngestWorkerTransferErrorAction)IngestWorkerAction.from(dto, "workerid", 100);
        assertEquals("transferError", action.getAction());
    }
}
