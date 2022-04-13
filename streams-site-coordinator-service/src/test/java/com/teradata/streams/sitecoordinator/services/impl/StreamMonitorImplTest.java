package com.teradata.streams.sitecoordinator.services.impl;

import com.teradata.streams.sitecoordinator.exceptions.StreamRuntimeError;
import com.teradata.streams.sitecoordinator.models.Stream;
import com.teradata.streams.sitecoordinator.models.StreamStatus;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.ActiveProfiles;

import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.Mockito.*;

@ActiveProfiles("test")
@SpringBootTest
class StreamMonitorImplTest {
    
    @Autowired
    StreamMonitorImpl streamMonitorImpl;
    
    @Autowired
    MeterRegistry meterRegistry;
    
    @BeforeEach
    void before() {
        streamMonitorImpl.getStreams().forEach(stream -> streamMonitorImpl.removeStream(stream.getId()));
    }
    
    @Test
    void testMonitorTracksStreamEnteringError() {
        String gaugeName = StreamMonitorImpl.METER_NAME_FORMAT.replace("{}", 
                StreamRuntimeError.NO_ERROR.name().toLowerCase());
        Gauge noErrorGauge = meterRegistry.get(gaugeName).gauge();
        gaugeName = StreamMonitorImpl.METER_NAME_FORMAT.replace("{}", StreamRuntimeError.CONSUME_ERROR.name().toLowerCase());
        Gauge consumeErrorGauge = meterRegistry.get(gaugeName).gauge();
        
        assertEquals(0, noErrorGauge.value());
        assertEquals(0, consumeErrorGauge.value());

        String streamId = "Stream123";
        Stream stream = Mockito.mock(Stream.class);
        StreamStatus streamStatus1 = mock(StreamStatus.class);
        AtomicReference<StreamStatus.STATE> state1 = mock(AtomicReference.class);
        when(stream.getId())
                .thenReturn(streamId);
        when(stream.getStreamStatus())
                .thenReturn(streamStatus1);
        when(streamStatus1.getCurrentState())
                .thenReturn(state1);

        streamMonitorImpl.registerStream(stream);
        assertEquals(1, noErrorGauge.value());
        assertEquals(0, consumeErrorGauge.value());
        
        streamMonitorImpl.updateStreamState(streamId, StreamRuntimeError.CONSUME_ERROR);
        assertEquals(0, noErrorGauge.value());
        assertEquals(1, consumeErrorGauge.value());
        
        streamMonitorImpl.removeStream(streamId);
        assertEquals(0, noErrorGauge.value());
        assertEquals(0, consumeErrorGauge.value());
    }
    
    @Test
    void testMonitorTracksSeveralStreams() {
        String gaugeName = StreamMonitorImpl.METER_NAME_FORMAT.replace("{}",
                StreamRuntimeError.NO_ERROR.name().toLowerCase());
        Gauge noErrorGauge = meterRegistry.get(gaugeName).gauge();
        gaugeName = StreamMonitorImpl.METER_NAME_FORMAT.replace("{}", StreamRuntimeError.CONSUME_ERROR.name().toLowerCase());
        Gauge consumeErrorGauge = meterRegistry.get(gaugeName).gauge();

        assertEquals(0, noErrorGauge.value());
        assertEquals(0, consumeErrorGauge.value());
        
        Stream stream1 = mock(Stream.class);
        StreamStatus streamStatus1 = mock(StreamStatus.class);
        AtomicReference<StreamStatus.STATE> state1 = mock(AtomicReference.class);
        when(stream1.getId())
                .thenReturn("stream1");
        when(stream1.getStreamStatus())
                .thenReturn(streamStatus1);
        when(streamStatus1.getCurrentState())
                .thenReturn(state1);
        
        Stream stream2 = mock(Stream.class);
        when(stream2.getId())
                .thenReturn("stream2");
        // Just use the same mocked stream status, it isn't relevant to the tests
        when(stream2.getStreamStatus())
                .thenReturn(streamStatus1);
        
        streamMonitorImpl.registerStream(stream1);
        streamMonitorImpl.updateStreamState(stream2.getId(), StreamRuntimeError.NO_ERROR);
        assertEquals(1, noErrorGauge.value());
        
        streamMonitorImpl.updateStreamState(stream1.getId(), StreamRuntimeError.CONSUME_ERROR);
        assertEquals(0, noErrorGauge.value());
        assertEquals(1, consumeErrorGauge.value());
        
        streamMonitorImpl.updateStreamState(stream2.getId(), StreamRuntimeError.CONSUME_ERROR);
        assertEquals(0, noErrorGauge.value());
        assertEquals(1, consumeErrorGauge.value());
        
        streamMonitorImpl.removeStream(stream1.getId());
        assertEquals(0, consumeErrorGauge.value());
        
        streamMonitorImpl.registerStream(stream1);
        assertEquals(1, noErrorGauge.value());
        assertEquals(0, consumeErrorGauge.value());
        
        streamMonitorImpl.registerStream(stream2);
        streamMonitorImpl.updateStreamState(stream2.getId(), StreamRuntimeError.CONSUME_ERROR);
        
        // 'Re-register' stream2, simulates ERROR -> STARTED transition
        streamMonitorImpl.registerStream(stream2);
        assertEquals(2, noErrorGauge.value());
        assertEquals(0, consumeErrorGauge.value());
        
        // cleanup
        streamMonitorImpl.removeStream(stream1.getId());
        streamMonitorImpl.removeStream(stream2.getId());

        assertEquals(0, noErrorGauge.value());
        assertEquals(0, consumeErrorGauge.value());
    }
    
    @Test
    void testMonitorHandlesNonexistentStreamsGracefully() {
        assertDoesNotThrow(() 
                -> streamMonitorImpl.updateStreamState("does not exist", StreamRuntimeError.NO_ERROR));
        assertDoesNotThrow(() -> streamMonitorImpl.removeStream("does not exist"));
        assertDoesNotThrow(() -> streamMonitorImpl.updateStreamStats("does not exist", 0, 0, 0, 0.0));
    }

}
