package com.teradata.streams.sitecoordinator.services.autoscaler;

import com.teradata.streams.sitecoordinator.dto.stream.StreamingConfigDTO;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.junit.jupiter.MockitoExtension;

import static org.junit.jupiter.api.Assertions.*;

@ExtendWith(MockitoExtension.class)
public class BridgeTest {
    @Test
    public void testBasic() {

        Bridge bridge = new Bridge();
        assertNotNull(bridge);

        StreamingConfigDTO config = new StreamingConfigDTO();
        Bridge.configureStreams(config);

        assertNotNull(bridge);
    }
}
