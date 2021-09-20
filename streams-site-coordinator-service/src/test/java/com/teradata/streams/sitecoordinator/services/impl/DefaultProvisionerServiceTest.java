package com.teradata.streams.sitecoordinator.services.impl;

import com.teradata.streams.sitecoordinator.dto.stream.StartStreamRequestDTO;
import com.teradata.streams.sitecoordinator.exceptions.InvalidConfigException;
import com.teradata.streams.sitecoordinator.models.DefaultStreamAllocationStrategy;
import com.teradata.streams.sitecoordinator.models.Stream;
import com.teradata.streams.sitecoordinator.models.StreamAllocationPlan;
import com.teradata.streams.sitecoordinator.models.StreamResource;
import com.teradata.streams.sitecoordinator.services.EventStreamingSystemService;
import com.teradata.streams.sitecoordinator.services.factories.EventStreamingSystemServiceFactory;
import com.teradata.streams.sitecoordinator.utils.MockModels;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InjectMocks;
import org.mockito.Mockito;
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
import static org.mockito.Mockito.when;


@ExtendWith(MockitoExtension.class)
public class DefaultProvisionerServiceTest {

    @InjectMocks
    private DefaultProvisionerService defaultProvisionerService;

    @Spy
    EventStreamingSystemServiceFactory eventStreamingSystemServiceFactory;

    @Test
    public void testStreamAllocationPlan() {
        StreamAllocationPlan streamAllocationPlan = new StreamAllocationPlan("demo",
                4, 2, new DefaultStreamAllocationStrategy(MockModels.getInstance().getPartitions(4)));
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
                5, 2, new DefaultStreamAllocationStrategy(MockModels.getInstance().getPartitions(5)));
        streamAllocationPlan.setWorkerIds(workers);
        pids = streamAllocationPlan.allocatePartitions("worker0");
        assertEquals(3, pids.size());
        pids = streamAllocationPlan.allocatePartitions("worker1");
        assertEquals(2, pids.size());

        streamAllocationPlan = new StreamAllocationPlan("demo",
                6, 2, new DefaultStreamAllocationStrategy(MockModels.getInstance().getPartitions(6)));
        streamAllocationPlan.setWorkerIds(workers);
        pids = streamAllocationPlan.allocatePartitions("worker0");
        assertEquals(3, pids.size());
        pids = streamAllocationPlan.allocatePartitions("worker1");
        assertEquals(3, pids.size());

        streamAllocationPlan = new StreamAllocationPlan("demo",
                6, 2, new DefaultStreamAllocationStrategy(MockModels.getInstance().getPartitions(6)));
        streamAllocationPlan.setWorkerIds(workers);
        pids = streamAllocationPlan.allocatePartitions("worker0");
        assertEquals(3, pids.size());
        pids = streamAllocationPlan.allocatePartitions("worker1");
        assertEquals(3, pids.size());

        streamAllocationPlan = new StreamAllocationPlan("demo",
                7, 2, new DefaultStreamAllocationStrategy(MockModels.getInstance().getPartitions(7)));
        streamAllocationPlan.setWorkerIds(workers);
        pids = streamAllocationPlan.allocatePartitions("worker0");
        assertEquals(4, pids.size());
        pids = streamAllocationPlan.allocatePartitions("worker1");
        assertEquals(3, pids.size());

        streamAllocationPlan = new StreamAllocationPlan("demo",
                4, 2, new DefaultStreamAllocationStrategy(MockModels.getInstance().getPartitions(4)));
        streamAllocationPlan.setWorkerIds(workers);
        pids = streamAllocationPlan.allocatePartitions("worker0");
        assertEquals(2, pids.size());
        pids = streamAllocationPlan.allocatePartitions("worker1");
        assertEquals(2, pids.size());

        final StreamAllocationPlan sap = new StreamAllocationPlan("demo",
                0, 0, new DefaultStreamAllocationStrategy(MockModels.getInstance().getPartitions(0)));
        assertThrows(IllegalArgumentException.class, () -> sap.setWorkerIds(workers));
        assertThrows(IllegalArgumentException.class, () -> sap.setWorkerIds(new ArrayList<>()));
    }

    @Test
    public void testProvision_kafkaDefaultThroughputScheme_shouldReturnStreamAllocationPlan()
            throws InvalidConfigException,
            IOException {
        // setup

        List<String> partitionList = new ArrayList<>();
        partitionList.add(Integer.toString(0));
        partitionList.add(Integer.toString(1));
        partitionList.add(Integer.toString(2));
        partitionList.add(Integer.toString(3));
        partitionList.add(Integer.toString(4));
        partitionList.add(Integer.toString(5));

        EventStreamingSystemService eventStreamingSystemService = Mockito.mock(KafkaLookupService.class);
        when(eventStreamingSystemServiceFactory.get(StartStreamRequestDTO.SystemType.KAFKA)).thenReturn(eventStreamingSystemService);
        when(eventStreamingSystemService.getTopicPartitionList(any())).thenReturn(partitionList);

        StartStreamRequestDTO startStreamRequestDTO = MockModels.getInstance().getValidStartStreamDTO();
        Stream stream = new StreamResource(startStreamRequestDTO);

        StreamAllocationPlan streamAllocationPlan =
                defaultProvisionerService.provision(stream);

        // verify
        assertEquals(2, streamAllocationPlan.numberOfWorkers(),
                "2 workers get 3 partitions each.");

    }

    @Test
    public void testProvision_kafkaPartitionCountZero_shouldThrowInvalidConfigException() throws InvalidConfigException,
            IOException {
        // setup
        List<String> partitionList = new ArrayList<>();
        EventStreamingSystemService eventStreamingSystemService = Mockito.mock(KafkaLookupService.class);
        when(eventStreamingSystemServiceFactory.get(StartStreamRequestDTO.SystemType.KAFKA)).thenReturn(eventStreamingSystemService);
        when(eventStreamingSystemService.getTopicPartitionList(any())).thenReturn(partitionList);

        StartStreamRequestDTO startStreamRequestDTO = MockModels.getInstance().getValidStartStreamDTO();
        Stream stream = new StreamResource(startStreamRequestDTO);

        // execute and verify
        assertThrows(InvalidConfigException.class,
                () -> defaultProvisionerService.provision(stream));

    }

    @Test
    public void testProvision_kinesisDefaultThroughputScheme_shouldReturnStreamAllocationPlan()
            throws InvalidConfigException,
            IOException {
        // setup
        List<String> partitionList = new ArrayList<>();
        partitionList.add(Integer.toString(0));
        partitionList.add(Integer.toString(1));
        partitionList.add(Integer.toString(2));
        EventStreamingSystemService eventStreamingSystemService = Mockito.mock(KinesisLookupService.class);
        when(eventStreamingSystemServiceFactory.get(StartStreamRequestDTO.SystemType.KINESIS)).thenReturn(eventStreamingSystemService);
        when(eventStreamingSystemService.getTopicPartitionList(any())).thenReturn(partitionList);

        StartStreamRequestDTO startStreamRequestDTO = MockModels.getInstance().getValidStartStreamKinesisDTO();
        Stream stream = new StreamResource(startStreamRequestDTO);

        StreamAllocationPlan streamAllocationPlan =
                defaultProvisionerService.provision(stream);

        // verify
        assertEquals(1, streamAllocationPlan.numberOfWorkers(),
                "1 worker gets 3 partitions");

    }
}
