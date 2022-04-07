package com.teradata.streams.sitecoordinator.services.autoscaler;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.junit.jupiter.MockitoExtension;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;

@ExtendWith(MockitoExtension.class)
public class DialsTest {
    @Test
    public void testValue() {

        assertEquals(Dials.Value.HISTORY_DEPTH.ordinal(), 0);
        assertEquals(Dials.Value.TIME_BETWEEN_EVAL_MS.ordinal(), 1);

        assertEquals(Dials.get(Dials.Value.HISTORY_DEPTH), 1000);
        assertEquals(Dials.get(Dials.Value.TIME_BETWEEN_EVAL_MS), 60000);

        assertEquals(null, Dials.Value.fromString("nonsense"));
        assertEquals(Dials.Value.GENERATION, Dials.Value.fromString("GENERATION"));

        Dials.Dial dial = new Dials.Dial();
        assertNotNull(dial);

        dial.setName("?");
        dial.setValue(0L);

        dial = new Dials.Dial(Dials.Value.GENERATION, 123L);
        assertNotNull(dial);

        Dials.Dial[] dials = Dials.getAll();
        assertEquals(14, dials.length);

        long generation = Dials.get(Dials.Value.GENERATION);
        Dials.set(dials);
        assertEquals(generation+1, Dials.get(Dials.Value.GENERATION));
    }
}
