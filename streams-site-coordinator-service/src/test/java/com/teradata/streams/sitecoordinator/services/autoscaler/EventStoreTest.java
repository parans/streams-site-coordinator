package com.teradata.streams.sitecoordinator.services.autoscaler;

import com.fasterxml.jackson.core.JsonProcessingException;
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

    @Test
    public void testDump() throws JsonProcessingException {
        String data = EventStore.get().dump();
        assertTrue(data.length()> 5000);
    }

    @Test
    public void testGetStatsInput() {

        EventStore.GetStatsInput gsi = new EventStore.GetStatsInput();
        assertEquals(Dials.get(Dials.Value.TIME_RECENT_MS), gsi.getDepthRecent());
        assertEquals(Dials.get(Dials.Value.TIME_SHORT_TERM_MS), gsi.getDepthShortTerm());
        assertEquals(Dials.get(Dials.Value.TIME_LONG_TERM_MS), gsi.getDepthLongTerm());

        String fake = "irrelevant";
        EventStore.GetStatsOutput gso = new EventStore.GetStatsOutput(fake, 12, 123);
        assertEquals(fake, gso.streamId);
    }

    @Test
    public void testGetStats() {
        EventStore.GetStatsOutput[] results = EventStore.get().getStats(new EventStore.GetStatsInput(), EventStore.now());
        if (results.length > 0) {
            assertNotEquals(0, results[0].streamId.length());
        }
    }
}
