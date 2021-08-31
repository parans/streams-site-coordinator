package com.teradata.streams.sitecoordinator.services.impl;

import com.teradata.streams.sitecoordinator.dto.stream.StartStreamRequestDTO;
import com.teradata.streams.sitecoordinator.exceptions.UnsupportedOperationException;
import com.teradata.streams.sitecoordinator.models.Stream;
import com.teradata.streams.sitecoordinator.models.StreamResource;
import com.teradata.streams.sitecoordinator.utils.MockModels;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InjectMocks;
import org.mockito.junit.jupiter.MockitoExtension;

import java.io.IOException;

import static org.junit.jupiter.api.Assertions.*;

@ExtendWith(MockitoExtension.class)
class KinesisLookupServiceTest {

    @InjectMocks
    private KinesisLookupService kinesisLookupService;


    @Test
    void testValidateConfig() throws IOException {
        StartStreamRequestDTO startStreamRequestDTO = MockModels.getInstance().getValidStartStreamDTO();
        Stream stream = new StreamResource(startStreamRequestDTO);

        assertThrows(UnsupportedOperationException.class,
                () -> kinesisLookupService.validateConfig(stream));
    }

    @Test
    void testGetTopics() throws IOException {
        StartStreamRequestDTO startStreamRequestDTO = MockModels.getInstance().getValidStartStreamDTO();
        Stream stream = new StreamResource(startStreamRequestDTO);

        assertThrows(UnsupportedOperationException.class,
                () -> kinesisLookupService.getTopics(stream.getSourceConfig()));
    }

    @Test
    void testGetTopicPartitionCount() throws IOException {
        StartStreamRequestDTO startStreamRequestDTO = MockModels.getInstance().getValidStartStreamDTO();
        Stream stream = new StreamResource(startStreamRequestDTO);

        assertThrows(UnsupportedOperationException.class,
                () -> kinesisLookupService.getTopicPartitionCount(stream.getSourceConfig()));
    }

    @Test
    void testUpdateOffsets() throws IOException {
        StartStreamRequestDTO startStreamRequestDTO = MockModels.getInstance().getValidStartStreamDTO();
        Stream stream = new StreamResource(startStreamRequestDTO);

        assertThrows(UnsupportedOperationException.class,
                () -> kinesisLookupService.updateOffsets(stream.getSourceConfig()));
    }
}
