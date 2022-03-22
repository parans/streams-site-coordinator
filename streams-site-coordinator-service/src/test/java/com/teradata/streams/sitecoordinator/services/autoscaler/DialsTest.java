package com.teradata.streams.sitecoordinator.services.autoscaler;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.junit.jupiter.MockitoExtension;

import static org.junit.jupiter.api.Assertions.assertEquals;

@ExtendWith(MockitoExtension.class)
public class DialsTest {
    @Test
    public void testValue() {

        assertEquals(Dials.Value.HISTORY_DEPTH.ordinal(), 0);
        assertEquals(Dials.Value.TIME_BETWEEN_EVAL_MS.ordinal(), 1);

        assertEquals(Dials.get(Dials.Value.HISTORY_DEPTH), 1000);
        assertEquals(Dials.get(Dials.Value.TIME_BETWEEN_EVAL_MS), 60000);
    }
}
