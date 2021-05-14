package com.teradata.streams.sitecoordinator.controllers;

import com.teradata.streams.sitecoordinator.ApplicationLauncher;
import com.teradata.streams.sitecoordinator.dto.stream.ColumnMetadataDTO;
import com.teradata.streams.sitecoordinator.dto.stream.QGTransferRequestDTO;
import com.teradata.streams.sitecoordinator.dto.stream.QGTransferResponseDTO;
import com.teradata.streams.sitecoordinator.exceptions.IngestExecutionException;
import com.teradata.streams.sitecoordinator.exceptions.InvalidConfigException;
import com.teradata.streams.sitecoordinator.exceptions.InvalidStreamStateException;
import com.teradata.streams.sitecoordinator.models.Stream;
import com.teradata.streams.sitecoordinator.models.StreamResource;
import com.teradata.streams.sitecoordinator.services.QGDataExportManager;
import com.teradata.streams.sitecoordinator.utils.MockModels;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.runner.RunWith;
import org.mockito.Mockito;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.http.ResponseEntity;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.junit4.SpringJUnit4ClassRunner;
import org.springframework.test.util.ReflectionTestUtils;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.when;

@ActiveProfiles("test")
@RunWith(SpringJUnit4ClassRunner.class)
@SpringBootTest(classes = ApplicationLauncher.class, properties = { "site-coordinator.stream.orchestrator.platform=dummy" })
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_EACH_TEST_METHOD)
public class QGMOperationsControllerTest {

    private QGDataExportManager exportManager;

    @Autowired
    private QGMOperationsController controller;

    @BeforeEach
    public void setup() {
        exportManager = Mockito.mock(QGDataExportManager.class);
        ReflectionTestUtils.setField(controller, "qgDataExportManager", exportManager);
    }

    @Test
    public void testGetDataCase() throws IOException, InvalidStreamStateException, InvalidConfigException {
        Stream stream = MockModels.getInstance().getStreamWithPlan();
        when(exportManager.getColumnMetadata(stream.getId(), false)).thenReturn(new ArrayList<>());
        ResponseEntity<List<ColumnMetadataDTO>> res = controller.getColumnMetadata(stream.getId());
        assertTrue( res.getStatusCode().is2xxSuccessful());
    }

    @Test
    public void testGetErrorCase() throws IOException, InvalidStreamStateException, InvalidConfigException {
        Stream stream = MockModels.getInstance().getStreamWithPlan();
        when(exportManager.getColumnMetadata(stream.getId(), false)).thenReturn(new ArrayList<>());
        ResponseEntity<List<ColumnMetadataDTO>> res = controller.getColumnMetadata(StreamResource.ERROR_STREAM_PREFIX.concat(stream.getId()));
        assertTrue( res.getStatusCode().is2xxSuccessful());
    }

    @Test
    public void testCommenceDataCase() throws IOException, InvalidStreamStateException, InvalidConfigException, IngestExecutionException {
        Stream stream = MockModels.getInstance().getStreamWithPlan();
        QGTransferResponseDTO dto = new QGTransferResponseDTO();
        dto.setStatus(QGTransferResponseDTO.STATUS.IN_PROGRESS);
        when(exportManager.executeTransferAndGetStatus(any(QGTransferRequestDTO.class))).thenReturn(new QGTransferResponseDTO());
        ResponseEntity<QGTransferResponseDTO> res = controller.commenceDataTransfer(stream.getId(), new QGTransferRequestDTO());
        assertTrue( res.getStatusCode().is2xxSuccessful());
    }

    @Test
    public void testCommenceErrorCase() throws IOException, InvalidStreamStateException, InvalidConfigException, IngestExecutionException {
        Stream stream = MockModels.getInstance().getStreamWithPlan();
        QGTransferResponseDTO dto = new QGTransferResponseDTO();
        dto.setStatus(QGTransferResponseDTO.STATUS.IN_PROGRESS);
        when(exportManager.executeTransferAndGetStatus(any(QGTransferRequestDTO.class))).thenReturn(new QGTransferResponseDTO());
        ResponseEntity<QGTransferResponseDTO> res = controller.commenceDataTransfer(StreamResource.ERROR_STREAM_PREFIX.concat(stream.getId()), new QGTransferRequestDTO());
        assertTrue( res.getStatusCode().is2xxSuccessful());
    }
}
