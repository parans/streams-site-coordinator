package com.teradata.streams.sitecoordinator.services.impl;

import com.teradata.streams.sitecoordinator.exceptions.InvalidConfigException;
import com.teradata.streams.sitecoordinator.models.DefaultStreamAllocationStrategy;
import com.teradata.streams.sitecoordinator.models.StreamAllocationPlan;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.stream.IntStream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

public class DefaultProvisionerServiceTest {

    @Test
    public void testNumberOfWorkers() throws InvalidConfigException {
        DefaultProvisionerService provisionerService = new DefaultProvisionerService();
        assertEquals(1, provisionerService.numberOfWorkers(1));
        assertEquals(1, provisionerService.numberOfWorkers(2));
        assertEquals(1, provisionerService.numberOfWorkers(3));
        assertEquals(2, provisionerService.numberOfWorkers(4));
        assertEquals(3, provisionerService.numberOfWorkers(7));
    }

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
}
