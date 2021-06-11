package com.teradata.streams.sitecoordinator.models;

import com.teradata.streams.sitecoordinator.dto.stream.ThroughputConfigDTO;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;

public class ThroughputConfigDTOTest {

    @Test
    public void testThroughputConfigDtoHappyCase() {
        ThroughputConfigDTO tcdto = new ThroughputConfigDTO();
        tcdto.setScheme(ThroughputConfigDTO.ThroughputScheme.AUTO);
        ThroughputConfigDTO.AutoThroughputSchemeConfig auto = new ThroughputConfigDTO.AutoThroughputSchemeConfig();
        auto.setProvisioningModel(ThroughputConfigDTO.ProvisioningModel.LOW);
        tcdto.setAutoConfig(auto);

        ThroughputConfigDTO.ManualThroughputSchemeConfig manual = new ThroughputConfigDTO.ManualThroughputSchemeConfig();
        manual.setMaxPartitionsPerWorker(2);
        manual.setMaxWorkers(3);
        tcdto.setManualConfig(manual);

        assertEquals(ThroughputConfigDTO.ThroughputScheme.AUTO, tcdto.getScheme());
        assertEquals(ThroughputConfigDTO.ProvisioningModel.LOW, tcdto.getAutoConfig().getProvisioningModel());
        assertEquals(3, tcdto.getManualConfig().getMaxWorkers());
        assertEquals(2, tcdto.getManualConfig().getMaxPartitionsPerWorker());
    }
}
