package com.teradata.streams.sitecoordinator.services.autoscaler;

import com.fasterxml.jackson.annotation.JsonAutoDetect;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.EnumMap;
import java.util.Map;

/**
 * Collection of dials affecting runtime behavior of autoscaler (and other components)
 * (these are not constant and might be changed at runtime)
 */
public class Dials {
    private static final Logger logger = LoggerFactory.getLogger(Dials.class);

    public enum Value { // see https://teraworks.teradata.com/display/TDMCLOUD/Autoscaling+algorithm for details
        HISTORY_DEPTH,
        TIME_BETWEEN_EVAL_MS,       // time period between checks
        TIME_BETWEEN_EXPANDS_MS,    // minimum time a stream should be in it's current state before scale outs
        TIME_BETWEEN_CONTACTS_MS,   // minimum time a stream should be in it's current state before scale ins
        TIME_BETWEEN_JITTER_MS,     // time between jitter calls (see https://teraworks.teradata.com/display/TDMCLOUD/Autoscaling+algorithm#Autoscalingalgorithm-Mutations)

        // see Trends section of https://teraworks.teradata.com/display/TDMCLOUD/Autoscaling%3A+Detecting+overload+and+underuse
        TIME_RECENT_MS,     // period of time that constitutes recent observations (A)
        TIME_SHORT_TERM_MS, // period of time that constitutes short-term observations (B)
        TIME_LONG_TERM_MS,  // period of time that constitutes long-term observations (C)

        MAX_WORKERS_PER_STREAM,     // maximum possible workers per stream
        MAX_WORKERS_TO_EXPAND,      // max # of workers to scale-out in one operation
        MAX_WORKERS_TO_CONTRACT,    // max # of workers to scale-in in one operation

        PROXIMITY_PERCENTS,     // how many %% (of a target value) a given value should be within to be considered "near"
        AFAR_PERCENTS,          // how many %% (of a target value) a given value should be outside to be considered "afar"

        GENERATION;             // version of the dials (for internal use/synchronization/change-detection)

        /**
         * Get Value from string without throwing an exception (if not found)
         * @param text
         * @return
         */
        public static Value fromString(String text) {
            try {
                return Value.valueOf(text);
            } catch (java.lang.IllegalArgumentException e) {
                return null;
            }
        }
    }

    /**
     * Returns the value of the given dial
     * @param v
     * @return
     */
    public static long get(Value v) {
        return values.get(v).longValue();
    }

    private static EnumMap<Value, Long> values;
    static {
        values = new EnumMap<>(Value.class);
        values.put(Value.HISTORY_DEPTH, 1000L);         // history depth: how many events to keep

        values.put(Value.TIME_BETWEEN_EVAL_MS, 60_000L); // time between evaluations for potential scale operation (millisec)
        values.put(Value.TIME_BETWEEN_EXPANDS_MS, 60_000L); // time between scale outs
        values.put(Value.TIME_BETWEEN_CONTACTS_MS, 60_000L); // time between scale ins
        values.put(Value.TIME_BETWEEN_JITTER_MS, 60_000L); // time between jitter calls

        values.put(Value.MAX_WORKERS_PER_STREAM, 20L);
        values.put(Value.MAX_WORKERS_TO_EXPAND, 1L); // max # of workers to scale-out in one operation
        values.put(Value.MAX_WORKERS_TO_CONTRACT, 1L);  // max # of workers to scale-in in one operation

        values.put(Value.TIME_RECENT_MS, 10000L);
        values.put(Value.TIME_SHORT_TERM_MS, 30000L);
        values.put(Value.TIME_LONG_TERM_MS, 60000L);

        values.put(Value.PROXIMITY_PERCENTS, 10L);  // how many percent does a value needs to be from a boundary to be considered 'near'
        values.put(Value.AFAR_PERCENTS, 20L);       // ... 'afar'

        values.put(Value.GENERATION, 1L);   // auto generated counter/version
    }

    @JsonAutoDetect(fieldVisibility = JsonAutoDetect.Visibility.ANY)
    public static class Dial {
        String name;
        Long value;

        Dial(Value name, Long value) {
            this.name = name.name();
            this.value = value;
        }
        public Dial() {
        }

        public void setName(String name) {
            this.name = name;
        }

        public void setValue(Long value) {
            this.value = value;
        }
    }

    /**
     * Get all the available Dials (name:value pairs)
     * @return
     */
    public static Dial[] getAll() {
        Dial[] result = new Dial[values.size()];

        int index = 0;
        for (Map.Entry<Value, Long> entry : values.entrySet()) {
            result[index] = new Dial(entry.getKey(), entry.getValue());
            index++;
        }

        return result;
    }

    /**
     * Set values of given Dials
     * @param data
     */
    public static void set(Dial[] data) {
        logger.trace("updating dials");
        if (data != null) {
            synchronized (values) {
                long generation = values.get(Value.GENERATION);
                for (int i = 0; i < data.length; i++) {
                    Value v = Value.fromString(data[i].name);
                    if (v != null) {
                        values.put(v, data[i].value);
                    } else {
                        logger.error("Unknown dial {}", data[i].name);
                    }
                }
                values.put(Value.GENERATION, generation+1);
            }
        }
    }
}
