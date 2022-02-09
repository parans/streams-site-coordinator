package com.teradata.streams.sitecoordinator.services.impl;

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
class StreamMonitorImplTest {
    
    @Autowired
    StreamMonitorImpl streamMonitorImpl;
    
    @Autowired
    MeterRegistry meterRegistry;
    
    @Test
    void testErrorMonitorTracksStreamEnteringError() {
        String gaugeName = StreamMonitorImpl.METER_NAME_FORMAT.replace("{}", 
                StreamRuntimeError.NO_ERROR.name().toLowerCase());
        Gauge noErrorGauge = meterRegistry.get(gaugeName).gauge();
        gaugeName = StreamMonitorImpl.METER_NAME_FORMAT.replace("{}", StreamRuntimeError.CONSUME_ERROR.name().toLowerCase());
        Gauge consumeErrorGauge = meterRegistry.get(gaugeName).gauge();
        
        assertEquals(0, noErrorGauge.value());
        assertEquals(0, consumeErrorGauge.value());

        String streamId = "Stream123";
        streamMonitorImpl.registerRunningStream(streamId);
        assertEquals(1, noErrorGauge.value());
        assertEquals(0, consumeErrorGauge.value());
        
        streamMonitorImpl.updateStreamState(streamId, StreamRuntimeError.CONSUME_ERROR);
        assertEquals(0, noErrorGauge.value());
        assertEquals(1, consumeErrorGauge.value());
        
        streamMonitorImpl.removeStreamState(streamId);
        assertEquals(0, noErrorGauge.value());
        assertEquals(0, consumeErrorGauge.value());
    }
    
    @Test
    void testErrorMonitorTracksSeveralStreams() {
        String gaugeName = StreamMonitorImpl.METER_NAME_FORMAT.replace("{}",
                StreamRuntimeError.NO_ERROR.name().toLowerCase());
        Gauge noErrorGauge = meterRegistry.get(gaugeName).gauge();
        gaugeName = StreamMonitorImpl.METER_NAME_FORMAT.replace("{}", StreamRuntimeError.CONSUME_ERROR.name().toLowerCase());
        Gauge consumeErrorGauge = meterRegistry.get(gaugeName).gauge();

        assertEquals(0, noErrorGauge.value());
        assertEquals(0, consumeErrorGauge.value());
        
        String stream1 = "stream1";
        String stream2 = "stream2";
        
        streamMonitorImpl.registerRunningStream(stream1);
        streamMonitorImpl.updateStreamState(stream2, StreamRuntimeError.NO_ERROR);
        assertEquals(2, noErrorGauge.value());
        
        streamMonitorImpl.updateStreamState(stream1, StreamRuntimeError.CONSUME_ERROR);
        assertEquals(1, noErrorGauge.value());
        assertEquals(1, consumeErrorGauge.value());
        
        streamMonitorImpl.updateStreamState(stream2, StreamRuntimeError.CONSUME_ERROR);
        assertEquals(0, noErrorGauge.value());
        assertEquals(2, consumeErrorGauge.value());
        
        streamMonitorImpl.removeStreamState(stream1);
        assertEquals(1, consumeErrorGauge.value());
        
        streamMonitorImpl.registerRunningStream(stream1);
        assertEquals(1, noErrorGauge.value());
        assertEquals(1, consumeErrorGauge.value());
        
        // 'Re-register' stream2, simulates ERROR -> STARTED transition
        streamMonitorImpl.registerRunningStream(stream2);
        assertEquals(2, noErrorGauge.value());
        assertEquals(0, consumeErrorGauge.value());
        
        // cleanup
        streamMonitorImpl.removeStreamState(stream1);
        streamMonitorImpl.removeStreamState(stream2);

        assertEquals(0, noErrorGauge.value());
        assertEquals(0, consumeErrorGauge.value());
    }
    
    @Test
    void testErrorMonitorHandlesNonexistentStreamsGracefully() {
        assertDoesNotThrow(() 
                -> streamMonitorImpl.updateStreamState("does not exist", StreamRuntimeError.NO_ERROR));
        assertDoesNotThrow(() -> streamMonitorImpl.removeStreamState("does not exist"));
    }

}
