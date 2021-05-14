package com.teradata.streams.sitecoordinator.models;

import com.teradata.streams.sitecoordinator.dto.stream.QGTransferRequestDTO;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;

public class QGTransferRequestDTOTests {

    @Test
    public void tesQgTransferRequestDTOGetterSetter() {
        QGTransferRequestDTO dto = new QGTransferRequestDTO();
        dto.setErrorRecords(false);
        dto.setQueryId("qid");
        dto.setStreamId("sid");
        assertEquals("qid", dto.getQueryId());
        assertEquals("sid", dto.getStreamId());
        assertEquals(false, dto.isErrorRecords());
    }
}
