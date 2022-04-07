package com.teradata.streams.sitecoordinator.services.autoscaler;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.junit.jupiter.MockitoExtension;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

@ExtendWith(MockitoExtension.class)
public class EventPayloadTest {
    @Test
    public void testValue() {
        String streamId = "some.stream.id.here";
        EventPayload one = new EventPayload(EventPayload.EVENT.STREAM_STARTED, streamId);
        one.setVersion("");        // version of the configuration
        one.setWorkers(12);        // # of active workers
        one.setPartitions(100);     // # of partitions the stream has

        // timing info
        long now = System.currentTimeMillis();
        one.setTimeStart(now);
        one.setTimeEnd(now + 10);

        // performance data
        one.setBytes(12345);
        one.setRecords(12);

        assertEquals(one.getStreamId(), streamId);

        assertEquals(12345, one.getBytes());
        one.getTimeEnd();
        one.setStreamId("");

        assertTrue(one.tooOld(now+100));
    }
}
