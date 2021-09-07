package com.teradata.streams.sitecoordinator.services.impl.metadata;

import com.teradata.streams.api.common.external.systems.SystemType;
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
        ReflectionTestUtils.setField(systemMetadataFactory, "kinesisMetadataService", new KinesisMetadataService());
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
    public void testSourceSystemMetadataService_kinesisSystem_shouldReturnKinesisMetadataService() {
        // execute
        SourceSystemMetadataService metadataService = systemMetadataFactory
                .getMetadataService(SystemType.KINESIS.toString());

        // verify
        assertEquals(KinesisMetadataService.class, metadataService.getClass());
    }

    @Test
    public void testSourceSystemMetadataService_invalidSystem_shouldThrowUnsupportedException() {
        // Execute and Verify

        assertThrows(UnsupportedOperationException.class, () -> systemMetadataFactory
                .getMetadataService(SystemType.TERADATA_DATABASE.toString()));
    }
}
