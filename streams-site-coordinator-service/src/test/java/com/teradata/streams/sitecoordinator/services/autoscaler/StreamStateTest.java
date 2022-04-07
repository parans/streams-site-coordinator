package com.teradata.streams.sitecoordinator.services.autoscaler;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.junit.jupiter.MockitoExtension;

import static org.junit.jupiter.api.Assertions.*;

@ExtendWith(MockitoExtension.class)
public class StreamStateTest {
    @Test
    public void testValue() {

        String streamId = "irrelevant";
        StreamState streamState = new StreamState(streamId);

        assertEquals(streamId, streamState.getStreamId());
        streamState.isActive();
        streamState.getWorkers();
        streamState.getPartitions();
        streamState.getTimeStarted();
        streamState.getTimeStartedThisConfiguration();

        streamState.setStreamId(streamId+"++");
        assertNotEquals(streamId, streamState.getStreamId());
    }
}
