package com.teradata.streams.sitecoordinator.services.autoscaler;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.junit.jupiter.MockitoExtension;

import static org.junit.jupiter.api.Assertions.*;

@ExtendWith(MockitoExtension.class)
public class EventStoreTest {
    @Test
    public void testValue() {
        String streamId = "some.stream.id.here";

        assertNotNull(EventStore.get());

        EventStore.get().store(new EventPayload(EventPayload.EVENT.STREAM_STARTED, streamId));

        EventStore.onStreamStart(streamId, 1, 1);
        EventStore.onStreamStop(streamId);
        EventStore.onStreamPerfData(streamId, EventStore.now(), EventStore.now(), 1234, 12);
        EventStore.onStreamConfigChange(streamId, 7);
    }
}
