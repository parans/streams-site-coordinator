package com.teradata.streams.sitecoordinator.models;

import com.teradata.streams.sitecoordinator.ApplicationLauncher;
import com.teradata.streams.sitecoordinator.dto.stream.ThroughputConfigDTO;
import org.junit.jupiter.api.Test;
import org.junit.runner.RunWith;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.junit4.SpringJUnit4ClassRunner;

import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

@ActiveProfiles("test")
@RunWith(SpringJUnit4ClassRunner.class)
@SpringBootTest(classes = ApplicationLauncher.class, properties = { "site-coordinator.stream.orchestrator.platform=vra" })
public class ThroughputConfigTest {

    @Test
    public void testNumberOfWorkers() {
        ThroughputScheme throughputScheme = new DefaultThroughputScheme();
        assertEquals(1, throughputScheme.numberOfWorkers(1));
        assertEquals(1, throughputScheme.numberOfWorkers(2));
        assertEquals(1, throughputScheme.numberOfWorkers(3));
        assertEquals(2, throughputScheme.numberOfWorkers(4));
        assertEquals(3, throughputScheme.numberOfWorkers(7));

        throughputScheme = new ManualThroughputScheme(3, 3);
        assertEquals(1, throughputScheme.numberOfWorkers(1));
        assertEquals(1, throughputScheme.numberOfWorkers(2));
        assertEquals(1, throughputScheme.numberOfWorkers(3));
        assertEquals(2, throughputScheme.numberOfWorkers(4));
        assertEquals(3, throughputScheme.numberOfWorkers(7));

        assertThrows(IllegalArgumentException.class, () -> new ManualThroughputScheme(null,-1));

        throughputScheme = new ManualThroughputScheme(3, 3);
        assertEquals(3, throughputScheme.numberOfWorkers(7));

        assertThrows(IllegalArgumentException.class, () -> new ManualThroughputScheme(-1, 3));
    }

    @Test
    public void testThroughputConfig() {
        ThroughputConfig config = ThroughputConfig.from(null);
        assertNotNull(config.getScheme());
        assertNull(config.getThroughputConfigDTO());
        assertEquals(1, config.getScheme().numberOfWorkers(3));

        ThroughputConfigDTO tcdto = new ThroughputConfigDTO();
        tcdto.setScheme(ThroughputConfigDTO.ThroughputScheme.AUTO);
        config = ThroughputConfig.from(tcdto);
        assertNotNull(config.getScheme());
        assertNotNull(config.getThroughputConfigDTO());
        assertEquals(1, config.getScheme().numberOfWorkers(3));

        tcdto.setScheme(ThroughputConfigDTO.ThroughputScheme.MANUAL);
        ThroughputConfigDTO.ManualThroughputSchemeConfig manual = new ThroughputConfigDTO.ManualThroughputSchemeConfig();
        manual.setMaxWorkers(3);
        manual.setMaxPartitionsPerWorker(1);
        tcdto.setManualConfig(manual);
        config = ThroughputConfig.from(tcdto);
        assertNotNull(config.getThroughputConfigDTO());
        assertNotNull(config.getThroughputConfigDTO());
        assertEquals(3, config.getScheme().numberOfWorkers(3));

        manual.setMaxPartitionsPerWorker(3);
        config = ThroughputConfig.from(tcdto);
        assertNotNull(config.getScheme());
        assertNotNull(config.getThroughputConfigDTO());
        assertEquals(1, config.getScheme().numberOfWorkers(3));
    }
}