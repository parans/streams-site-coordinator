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

        Dials.Dial one = new Dials.Dial();
        one.setName(Dials.Value.TIME_BETWEEN_EVAL_MS.name());
        one.setValue(45678L);

        Dials.Dial two = new Dials.Dial();
        two.setName(Dials.Value.HISTORY_DEPTH.name());
        two.setValue(678L);

        Dials.Dial[] news = {one, two};
        Dials.set(news);

        assertEquals(678L,  Dials.get(Dials.Value.HISTORY_DEPTH));
        assertEquals(45678L, Dials.get(Dials.Value.TIME_BETWEEN_EVAL_MS));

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
