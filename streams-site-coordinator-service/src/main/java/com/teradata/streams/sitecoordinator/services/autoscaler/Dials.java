package com.teradata.streams.sitecoordinator.services.autoscaler;

import java.util.EnumMap;
import java.util.HashMap;
import java.util.Map;

/**
 * Collection of dials affecting runtime behavior of autoscaler (and other components)
 * (these are not constant and might be changed at runtime)
 */
public class Dials {
    public enum Value {
        HISTORY_DEPTH,
        TIME_BETWEEN_EVAL_MS;
    }

    public static long get(Value v) {
        return values.get(v).longValue();
    }

    // private static final Map<int, Long> values;
    private static EnumMap<Value, Long> values;
    static {
        values = new EnumMap<>(Value.class);
        values.put(Value.HISTORY_DEPTH, 1000L);         // history depth: how many events to keep
        values.put(Value.TIME_BETWEEN_EVAL_MS, 60000L); // time between evaluations for potential scale operation (millisec)
    }
}
