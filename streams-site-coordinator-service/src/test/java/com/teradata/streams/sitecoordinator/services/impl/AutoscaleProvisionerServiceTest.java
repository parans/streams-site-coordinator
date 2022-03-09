package com.teradata.streams.sitecoordinator.services.impl;

import com.teradata.streams.sitecoordinator.dto.stream.StartStreamRequestDTO;
import com.teradata.streams.sitecoordinator.exceptions.InvalidConfigException;
import com.teradata.streams.sitecoordinator.models.Stream;
import com.teradata.streams.sitecoordinator.models.StreamAllocationPlan;
import com.teradata.streams.sitecoordinator.models.StreamResource;
import com.teradata.streams.sitecoordinator.utils.MockModels;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InjectMocks;
import org.mockito.junit.jupiter.MockitoExtension;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

@ExtendWith(MockitoExtension.class)
public class AutoscaleProvisionerServiceTest {

    @InjectMocks
    private AutoscaleProvisionerService autoscaleProvisionerService;

    @Test
    public void testProvision_AutoscaleThroughputScheme_shouldReturnStreamAllocationPlan()
            throws InvalidConfigException,
            IOException {
        // setup

        List<String> activePartitionList = new ArrayList<>();
        activePartitionList.add(Integer.toString(0));
        activePartitionList.add(Integer.toString(1));
        activePartitionList.add(Integer.toString(2));
        activePartitionList.add(Integer.toString(3));
        activePartitionList.add(Integer.toString(4));
        activePartitionList.add(Integer.toString(5));

        StartStreamRequestDTO startStreamRequestDTO = MockModels.getInstance().getValidStartStreamDTO();
        Stream stream = new StreamResource(startStreamRequestDTO);

        StreamAllocationPlan streamAllocationPlan =
                autoscaleProvisionerService.provision(stream, activePartitionList);

        // verify
        assertEquals(2, streamAllocationPlan.numberOfWorkers(),
                "2 workers get 3 partitions each.");

        // should throw on empty list
        List<String> emptyPartitionList = new ArrayList<>();
        assertThrows(InvalidConfigException.class,
                () -> autoscaleProvisionerService.provision(stream, emptyPartitionList));
    }

    @Test
    public void testProvision_partitionCountZero_shouldThrowInvalidConfigException() throws InvalidConfigException,
            IOException {
        // setup
        List<String> activePartitionList = new ArrayList<>();

        StartStreamRequestDTO startStreamRequestDTO = MockModels.getInstance().getValidStartStreamDTO();
        Stream stream = new StreamResource(startStreamRequestDTO);

        // execute and verify
        assertThrows(InvalidConfigException.class,
                () -> autoscaleProvisionerService.provision(stream, activePartitionList));

    }
}
