package com.teradata.streams.sitecoordinator.models;

import com.teradata.streams.sitecoordinator.dto.stream.StreamConfigChangeRequestDTO;
import com.teradata.streams.sitecoordinator.dto.stream.StreamingConfigDTO;
import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;

public class StreamingConfigDTOTest {

    @Test
    public void testStreamingConfigDTO() {
        StreamingConfigDTO streaming = new StreamingConfigDTO();

        {
            streaming.setScalerID("aaa");
            streaming.setConfiguration("bbb");
            streaming.setTracker("ccc");

            HashMap<String, StreamConfigChangeRequestDTO> streams = new HashMap<>();

            String streamId = "stream-0001";

            StreamConfigChangeRequestDTO enable = new StreamConfigChangeRequestDTO();
            enable.setStreamId(streamId);
            enable.setOperation(StreamConfigChangeRequestDTO.ConfigChangeType.AUTOSCALE_ENABLED);
            streams.put(streamId, enable);

            StreamConfigChangeRequestDTO disable = new StreamConfigChangeRequestDTO();
            disable.setStreamId(streamId);
            disable.setOperation(StreamConfigChangeRequestDTO.ConfigChangeType.AUTOSCALE_DISABLED);
            streams.put(streamId, disable);

            StreamConfigChangeRequestDTO one = new StreamConfigChangeRequestDTO();
            one.setStreamId(streamId);
            one.setOperation(StreamConfigChangeRequestDTO.ConfigChangeType.SCALE_IN);
            one.setVersion("eee");
            one.setTarget(12345);
            one.setReason("fff");
            streams.put(streamId, one);

            StreamConfigChangeRequestDTO two = new StreamConfigChangeRequestDTO();
            two.setStreamId("stream-0022");
            two.setOperation(StreamConfigChangeRequestDTO.ConfigChangeType.SCALE_OUT);
            two.setVersion("hhh");
            two.setTarget(666);
            two.setReason("iii");
            streams.put("stream-0022", two);

            streaming.setStreams(streams);
        }

        assertEquals("aaa", streaming.getScalerID());
        assertEquals("bbb", streaming.getConfiguration());
        assertEquals("ccc", streaming.getTracker());

        Map<String, StreamConfigChangeRequestDTO> streamsBack = streaming.getStreams();
        assertEquals(2, streamsBack.size());

        StreamConfigChangeRequestDTO request = streamsBack.get("stream-0001");
        assertEquals(StreamConfigChangeRequestDTO.ConfigChangeType.SCALE_IN, request.getOperation());
        assertEquals("eee", request.getVersion());
        assertEquals(12345, request.getTarget());
        assertEquals("fff", request.getReason());

        request = streamsBack.get("stream-0022");
        assertEquals(StreamConfigChangeRequestDTO.ConfigChangeType.SCALE_OUT, request.getOperation());
        assertEquals("hhh", request.getVersion());
        assertEquals(666, request.getTarget());
        assertEquals("iii", request.getReason());
    }
}
