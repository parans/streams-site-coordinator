package com.teradata.streams.sitecoordinator.models;

import com.teradata.streams.sitecoordinator.exceptions.StreamRuntimeError;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.ActiveProfiles;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;

@ActiveProfiles("test")
@SpringBootTest
class StreamErrorMonitorTest {
    
    @Autowired
    StreamErrorMonitor streamErrorMonitor;
    
    @Autowired
    MeterRegistry meterRegistry;
    
    @Test
    void testErrorMonitorTracksStreamEnteringError() {
        String gaugeName = StreamErrorMonitor.METER_NAME_FORMAT.replace("{}", 
                StreamRuntimeError.NO_ERROR.name().toLowerCase());
        Gauge noErrorGauge = meterRegistry.get(gaugeName).gauge();
        gaugeName = StreamErrorMonitor.METER_NAME_FORMAT.replace("{}", StreamRuntimeError.CONSUME_ERROR.name().toLowerCase());
        Gauge consumeErrorGauge = meterRegistry.get(gaugeName).gauge();
        
        assertEquals(0, noErrorGauge.value());
        assertEquals(0, consumeErrorGauge.value());

        String streamId = "Stream123";
        streamErrorMonitor.registerRunningStream(streamId);
        assertEquals(1, noErrorGauge.value());
        assertEquals(0, consumeErrorGauge.value());
        
        streamErrorMonitor.updateStreamState(streamId, StreamRuntimeError.CONSUME_ERROR);
        assertEquals(0, noErrorGauge.value());
        assertEquals(1, consumeErrorGauge.value());
        
        streamErrorMonitor.removeStreamState(streamId);
        assertEquals(0, noErrorGauge.value());
        assertEquals(0, consumeErrorGauge.value());
    }
    
    @Test
    void testErrorMonitorTracksSeveralStreams() {
        String gaugeName = StreamErrorMonitor.METER_NAME_FORMAT.replace("{}",
                StreamRuntimeError.NO_ERROR.name().toLowerCase());
        Gauge noErrorGauge = meterRegistry.get(gaugeName).gauge();
        gaugeName = StreamErrorMonitor.METER_NAME_FORMAT.replace("{}", StreamRuntimeError.CONSUME_ERROR.name().toLowerCase());
        Gauge consumeErrorGauge = meterRegistry.get(gaugeName).gauge();

        assertEquals(0, noErrorGauge.value());
        assertEquals(0, consumeErrorGauge.value());
        
        String stream1 = "stream1";
        String stream2 = "stream2";
        
        streamErrorMonitor.registerRunningStream(stream1);
        streamErrorMonitor.updateStreamState(stream2, StreamRuntimeError.NO_ERROR);
        assertEquals(2, noErrorGauge.value());
        
        streamErrorMonitor.updateStreamState(stream1, StreamRuntimeError.CONSUME_ERROR);
        assertEquals(1, noErrorGauge.value());
        assertEquals(1, consumeErrorGauge.value());
        
        streamErrorMonitor.updateStreamState(stream2, StreamRuntimeError.CONSUME_ERROR);
        assertEquals(0, noErrorGauge.value());
        assertEquals(2, consumeErrorGauge.value());
        
        streamErrorMonitor.removeStreamState(stream1);
        assertEquals(1, consumeErrorGauge.value());
        
        streamErrorMonitor.registerRunningStream(stream1);
        assertEquals(1, noErrorGauge.value());
        assertEquals(1, consumeErrorGauge.value());
        
        // 'Re-register' stream2, simulates ERROR -> STARTED transition
        streamErrorMonitor.registerRunningStream(stream2);
        assertEquals(2, noErrorGauge.value());
        assertEquals(0, consumeErrorGauge.value());
        
        // cleanup
        streamErrorMonitor.removeStreamState(stream1);
        streamErrorMonitor.removeStreamState(stream2);

        assertEquals(0, noErrorGauge.value());
        assertEquals(0, consumeErrorGauge.value());
    }
    
    @Test
    void testErrorMonitorHandlesNonexistentStreamsGracefully() {
        assertDoesNotThrow(() 
                -> streamErrorMonitor.updateStreamState("does not exist", StreamRuntimeError.NO_ERROR));
        assertDoesNotThrow(() -> streamErrorMonitor.removeStreamState("does not exist"));
    }

}
