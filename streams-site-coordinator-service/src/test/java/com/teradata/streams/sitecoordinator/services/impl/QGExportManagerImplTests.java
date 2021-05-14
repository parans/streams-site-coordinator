package com.teradata.streams.sitecoordinator.services.impl;

import com.teradata.streams.sitecoordinator.ApplicationLauncher;
import com.teradata.streams.sitecoordinator.dto.stream.ColumnMetadataDTO;
import com.teradata.streams.sitecoordinator.exceptions.InvalidConfigException;
import com.teradata.streams.sitecoordinator.exceptions.InvalidStreamStateException;
import com.teradata.streams.sitecoordinator.models.Stream;
import com.teradata.streams.sitecoordinator.models.StreamStatus;
import com.teradata.streams.sitecoordinator.services.QGDataExportManager;
import com.teradata.streams.sitecoordinator.services.SiteManager;
import com.teradata.streams.sitecoordinator.utils.MockModels;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.junit4.SpringJUnit4ClassRunner;

import java.io.IOException;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;

@ActiveProfiles("test")
@RunWith(SpringJUnit4ClassRunner.class)
@SpringBootTest(classes = ApplicationLauncher.class)
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_EACH_TEST_METHOD)
public class QGExportManagerImplTests {
    @Autowired
    private SiteManager siteManager;

    @Autowired
    private QGDataExportManager qgDataExportManager;

    @Test
    public void testColumnMetadata() throws IOException, InvalidStreamStateException, InvalidConfigException {
        Stream stream = MockModels.getInstance().getStreamWithPlan();
        siteManager.registerStream(stream);
        stream.getStreamStatus().getCurrentState().set(StreamStatus.STATE.ACTIVE);
        List<ColumnMetadataDTO> columnMd = qgDataExportManager.getColumnMetadata(stream.getId(), false);
        assertEquals(5, columnMd.size());
    }
}
