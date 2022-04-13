package com.teradata.streams.sitecoordinator.services.impl;

import com.teradata.streams.sitecoordinator.ancillary.RecordBatchTunerService;
import com.teradata.streams.sitecoordinator.dto.stream.ColumnMetadataDTO;
import com.teradata.streams.sitecoordinator.dto.stream.QGTransferRequestDTO;
import com.teradata.streams.sitecoordinator.dto.stream.RecordFieldTranslationRuleDTO;
import com.teradata.streams.sitecoordinator.dto.worker.IngestTransferTaskStatusDTO;
import com.teradata.streams.sitecoordinator.exceptions.IngestExecutionException;
import com.teradata.streams.sitecoordinator.exceptions.InvalidConfigException;
import com.teradata.streams.sitecoordinator.exceptions.InvalidStreamStateException;
import com.teradata.streams.sitecoordinator.exceptions.ResourceNotFoundException;
import com.teradata.streams.sitecoordinator.models.ShreddingConfig;
import com.teradata.streams.sitecoordinator.models.Stream;
import com.teradata.streams.sitecoordinator.models.StreamResource;
import com.teradata.streams.sitecoordinator.models.StreamStatus;
import com.teradata.streams.sitecoordinator.models.Worker;
import com.teradata.streams.sitecoordinator.services.QGDataExportManager;
import com.teradata.streams.sitecoordinator.services.StreamMonitor;
import com.teradata.streams.sitecoordinator.services.WorkerManager;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.Mockito.*;

class QGExportManagerImplTests {
    private final StreamMonitor streamMonitor = mock(StreamMonitor.class);
    private final RecordBatchTunerService recordBatchTunerService = mock(RecordBatchTunerService.class);
    private final WorkerManager workerManager = mock(WorkerManager.class);
    private final Stream stream = mock(StreamResource.class);
    private final StreamStatus streamStatus = mock(StreamStatus.class);

    private static final String streamId = "streamId";
    
    private final MeterRegistry meterRegistry = new SimpleMeterRegistry();
    
    private final QGDataExportManager qgDataExportManager = new QGDataExportManagerImpl(meterRegistry, workerManager,
            streamMonitor, recordBatchTunerService);
    
    @BeforeEach
    void before() {
        try {
            doReturn(stream)
                    .when(streamMonitor)
                    .getStream(streamId);
        } catch (ResourceNotFoundException e) {
            e.printStackTrace();
        }
        
        // Setup Stream
        AtomicReference<StreamStatus.STATE> mockState = mock(AtomicReference.class);
        ShreddingConfig mockShreddingConfig = mock(ShreddingConfig.class);
        
        RecordFieldTranslationRuleDTO rule1 = new RecordFieldTranslationRuleDTO();
        rule1.setDataType("CHAR");
        rule1.setTargetColumn("column1");
        rule1.setPrecision(0);
        rule1.setScale(0);
        rule1.setCharacterType(1);

        RecordFieldTranslationRuleDTO rule2 = new RecordFieldTranslationRuleDTO();
        rule2.setDataType("BLOB");
        rule2.setTargetColumn("column2");
        rule2.setPrecision(5);
        rule2.setScale(10);
        rule2.setCharacterType(200);
        
        List<RecordFieldTranslationRuleDTO> mockTransformationRules = List.of(rule1, rule2);
        when(stream.getStreamStatus())
                .thenReturn(streamStatus);
        when(streamStatus.getCurrentState())
                .thenReturn(mockState);
        when(mockState.get())
                .thenReturn(StreamStatus.STATE.ACTIVE);
        when(stream.getShreddingConfig())
                .thenReturn(mockShreddingConfig);
        when(mockShreddingConfig.getTransformationRules())
                .thenReturn(mockTransformationRules);
    }

    @Test
    void testColumnMetadata() throws InvalidStreamStateException, InvalidConfigException {
        List<ColumnMetadataDTO> columnMd = qgDataExportManager.getColumnMetadata(streamId, false);
        assertEquals(2, columnMd.size());
    }
    
    @Test
    void testStreamStatusIsUpdatedWhenWorkersReportStatus() throws IngestExecutionException,
            InvalidStreamStateException, InvalidConfigException {
        executeTransfer();

        String workerId = "workerId";
        long oldestTimestampMs = 1630458630341L;
        long averageTimestampMs = 1630458643752L;
        int transferredCount = 1024;
        long transferredBytes = 5000;
        Map<String, String> transferredOffsets = Map.of("0", "1");
        
        IngestTransferTaskStatusDTO taskStatusDto = new IngestTransferTaskStatusDTO();
        taskStatusDto.setQueryId("queryId");
        taskStatusDto.setStreamId(streamId);
        taskStatusDto.setOldestTimestampMs(oldestTimestampMs);
        taskStatusDto.setAverageTimestampMs(averageTimestampMs);
        taskStatusDto.setTransferredCount(transferredCount);
        taskStatusDto.setTransferredBytes(transferredBytes);
        taskStatusDto.setTransferredOffsets(transferredOffsets);
        
        qgDataExportManager.accumulateTransferResult(workerId, taskStatusDto);
        
        verify(streamStatus)
                .updateOffset("0", "1");
        verify(streamStatus)
                .updateStats(workerId, taskStatusDto, false);
    }
    
    private void executeTransfer() throws IngestExecutionException, InvalidStreamStateException, InvalidConfigException {
        QGTransferRequestDTO transferRequestDTO = new QGTransferRequestDTO();
        transferRequestDTO.setQueryId("queryId");
        transferRequestDTO.setStreamId(streamId);
        transferRequestDTO.setInitiatorColumns("columns");
        transferRequestDTO.setConfigInfo("configInfo");
        transferRequestDTO.setQueryGridConfiguration(Collections.emptyMap());
        
        Worker mockWorker = mock(Worker.class);
        when(mockWorker.getId())
                .thenReturn("workerId");
        when(workerManager.getActiveWorkers(stream))
                .thenReturn(List.of(mockWorker));
        
        qgDataExportManager.executeTransferAndGetStatus(transferRequestDTO);
    }

}
