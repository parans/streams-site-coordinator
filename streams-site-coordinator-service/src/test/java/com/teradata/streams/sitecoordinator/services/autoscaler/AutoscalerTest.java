package com.teradata.streams.sitecoordinator.services.autoscaler;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.junit.jupiter.MockitoExtension;

import static org.junit.jupiter.api.Assertions.*;

@ExtendWith(MockitoExtension.class)
public class AutoscalerTest {
    @Test
    public void testValue() {

        Autoscaler scaler = Autoscaler.get();
        assertNotNull(scaler);

        assertTrue(Autoscaler.ACTION.NO_ACTION != Autoscaler.ACTION.SCALE_OUT);
        assertTrue(Autoscaler.ACTION.SCALE_IN != Autoscaler.ACTION.JITTER_IN);
        assertTrue(Autoscaler.ACTION.JITTER_IN != Autoscaler.ACTION.JITTER_OUT);

        assertEquals(Dials.Value.HISTORY_DEPTH.ordinal(), 0);
        assertEquals(Dials.Value.TIME_BETWEEN_EVAL_MS.ordinal(), 1);

        String fake = "stream.id";
        Autoscaler.get().enable(fake);
        Autoscaler.get().disable(fake);
    }
    @Test
    public void testRun() throws InterruptedException {

        // set pause time low enough
        Dials.Dial[] dials = {new Dials.Dial(Dials.Value.TIME_BETWEEN_EVAL_MS, 50L)};
        Dials.set(dials);

        Autoscaler scaler = Autoscaler.get();
        assertNotNull(scaler);

        String fake = "stream.id";
        Autoscaler.get().enable(fake);

        EventStore.onStreamStart(fake, 4, 4);

        Thread.sleep(2000);
        long now = EventStore.now();
        EventStore.onStreamPerfData(fake, now-1000, now, 123456, 12);

        Thread.sleep(2000);
        now = EventStore.now();
        EventStore.onStreamPerfData(fake, now-1000, now, 123456, 12);

        // this is bad (sleeping), but we need to let parallel thread pick up the work
        Thread.sleep(5000);
    }
}
