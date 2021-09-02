package com.teradata.streams.sitecoordinator.services.impl;

import com.teradata.streams.sitecoordinator.dto.stream.StartStreamRequestDTO;
import com.teradata.streams.sitecoordinator.exceptions.InvalidConfigException;
import com.teradata.streams.sitecoordinator.models.DefaultStreamAllocationStrategy;
import com.teradata.streams.sitecoordinator.models.Stream;
import com.teradata.streams.sitecoordinator.models.StreamAllocationPlan;
import com.teradata.streams.sitecoordinator.models.StreamResource;
import com.teradata.streams.sitecoordinator.utils.MockModels;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InjectMocks;
import org.mockito.Spy;
import org.mockito.junit.jupiter.MockitoExtension;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.stream.IntStream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doReturn;


@ExtendWith(MockitoExtension.class)
public class DefaultProvisionerServiceTest {

    @InjectMocks
    private DefaultProvisionerService defaultProvisionerService;

    @Spy
    private  KafkaLookupService kafkaLookupService;

    @Test
    public void testStreamAllocationPlan() {
        StreamAllocationPlan streamAllocationPlan = new StreamAllocationPlan("demo",
                4, 2, new DefaultStreamAllocationStrategy(4));
        List<String> workers = Arrays.asList("worker0", "worker1");
        streamAllocationPlan.setWorkerIds(workers);
        final List<String> partitionIds = streamAllocationPlan.allocatePartitions("worker0");
        assertEquals(2, partitionIds.size());
        IntStream.range(0, partitionIds.size()).forEach(idx -> {
            assertEquals(Integer.toString(idx), partitionIds.get(idx));
        });
        List<String> pids = streamAllocationPlan.allocatePartitions("worker1");
        assertEquals(2, pids.size());

        streamAllocationPlan = new StreamAllocationPlan("demo",
                5, 2, new DefaultStreamAllocationStrategy(5));
        streamAllocationPlan.setWorkerIds(workers);
        pids = streamAllocationPlan.allocatePartitions("worker0");
        assertEquals(3, pids.size());
        pids = streamAllocationPlan.allocatePartitions("worker1");
        assertEquals(2, pids.size());

        streamAllocationPlan = new StreamAllocationPlan("demo",
                6, 2, new DefaultStreamAllocationStrategy(6));
        streamAllocationPlan.setWorkerIds(workers);
        pids = streamAllocationPlan.allocatePartitions("worker0");
        assertEquals(3, pids.size());
        pids = streamAllocationPlan.allocatePartitions("worker1");
        assertEquals(3, pids.size());

        streamAllocationPlan = new StreamAllocationPlan("demo",
                6, 2, new DefaultStreamAllocationStrategy(6));
        streamAllocationPlan.setWorkerIds(workers);
        pids = streamAllocationPlan.allocatePartitions("worker0");
        assertEquals(3, pids.size());
        pids = streamAllocationPlan.allocatePartitions("worker1");
        assertEquals(3, pids.size());

        streamAllocationPlan = new StreamAllocationPlan("demo",
                7, 2, new DefaultStreamAllocationStrategy(7));
        streamAllocationPlan.setWorkerIds(workers);
        pids = streamAllocationPlan.allocatePartitions("worker0");
        assertEquals(4, pids.size());
        pids = streamAllocationPlan.allocatePartitions("worker1");
        assertEquals(3, pids.size());

        streamAllocationPlan = new StreamAllocationPlan("demo",
                4, 2, new DefaultStreamAllocationStrategy(4));
        streamAllocationPlan.setWorkerIds(workers);
        pids = streamAllocationPlan.allocatePartitions("worker0");
        assertEquals(2, pids.size());
        pids = streamAllocationPlan.allocatePartitions("worker1");
        assertEquals(2, pids.size());

        final StreamAllocationPlan sap = new StreamAllocationPlan("demo",
                0, 0, new DefaultStreamAllocationStrategy(0));
        assertThrows(IllegalArgumentException.class, () -> sap.setWorkerIds(workers));
        assertThrows(IllegalArgumentException.class, () -> sap.setWorkerIds(new ArrayList<>()));
    }

    @Test
    public void testProvision_defaultThroughputScheme_shouldReturnStreamAllocationPlan() throws InvalidConfigException,
            IOException {
        doReturn(1).when(kafkaLookupService).getTopicPartitionCount(any());

        StartStreamRequestDTO startStreamRequestDTO = MockModels.getInstance().getValidStartStreamDTO();
        Stream stream = new StreamResource(startStreamRequestDTO);

        StreamAllocationPlan streamAllocationPlan =
                defaultProvisionerService.provision(stream);

        assertEquals(1, streamAllocationPlan.numberOfWorkers());

    }

    @Test
    public void testProvision_partitionCountZero_shouldThrowInvalidConfigException() throws InvalidConfigException,
            IOException {
        doReturn(0).when(kafkaLookupService).getTopicPartitionCount(any());

        StartStreamRequestDTO startStreamRequestDTO = MockModels.getInstance().getValidStartStreamDTO();
        Stream stream = new StreamResource(startStreamRequestDTO);

        assertThrows(InvalidConfigException.class,
                () -> defaultProvisionerService.provision(stream));

    }
}
