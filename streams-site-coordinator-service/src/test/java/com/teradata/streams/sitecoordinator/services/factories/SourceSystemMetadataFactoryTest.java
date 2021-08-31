package com.teradata.streams.sitecoordinator.services.factories;

import com.teradata.streams.api.common.external.systems.SystemType;
import com.teradata.streams.sitecoordinator.services.impl.metadata.KafkaMetadataService;
import com.teradata.streams.sitecoordinator.services.impl.metadata.SourceSystemMetadataService;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InjectMocks;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.test.util.ReflectionTestUtils;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

@ExtendWith(MockitoExtension.class)
public class SourceSystemMetadataFactoryTest {
    @InjectMocks
    SourceSystemMetadataFactory systemMetadataFactory;

    @BeforeEach
    public void setUp() {
        ReflectionTestUtils.setField(systemMetadataFactory, "kafkaMetadataService", new KafkaMetadataService());
    }

    @Test
    public void testSourceSystemMetadataService_kafkaSystem_shouldReturnKafkaMetadataService() {
        // execute
        SourceSystemMetadataService metadataService = systemMetadataFactory
                .getMetadataService(SystemType.KAFKA.toString());

        // verify
        assertEquals(KafkaMetadataService.class, metadataService.getClass());
    }

    @Test
    public void testSourceSystemMetadataService_invalidSystem_shouldThrowUnsupportedException() {
        // Execute and Verify

        assertThrows(UnsupportedOperationException.class, () -> systemMetadataFactory
                .getMetadataService("KINESIS"));
    }
}
