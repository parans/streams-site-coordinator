package com.teradata.streams.sitecoordinator.models;

import org.junit.jupiter.api.Test;

import java.time.Instant;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;

class StreamStatusTest {
    
    @Test
    void testMaxLatencyReturnsZeroAsDefault() {
        StreamStatus streamStatus = new StreamStatus();
        assertEquals(0, streamStatus.getMaxLatencyMs());
    }
    
    @Test
    void testAverageLatencyReturnsZeroAsDefault() {
        StreamStatus streamStatus = new StreamStatus();
        assertEquals(0, streamStatus.getAverageLatencyMs());
    }
    
    @Test
    void testThroughputReturnsZeroAsDefault() {
        StreamStatus streamStatus = new StreamStatus();
        assertEquals(0, streamStatus.getThroughput());
    }
    
    @Test
    void testStatsAreUpdatedAfterAnIngestOccursWithOneWorker() {
        StreamStatus streamStatus = new StreamStatus();
        String worker = "worker";
        Instant oldestTimestamp = Instant.ofEpochMilli(1631725943000L);
        Instant averageTimestamp = oldestTimestamp.plusMillis(3500);
        Instant finishedTimestamp = averageTimestamp.plusMillis(1500);
        long recordsExported = 55;
        
        streamStatus.updateLatencyStats(worker, oldestTimestamp.toEpochMilli(), averageTimestamp.toEpochMilli(), 
                recordsExported);
        assertEquals(0, streamStatus.getThroughput());
        assertEquals(0, streamStatus.getAverageLatencyMs());
        assertEquals(0, streamStatus.getMaxLatencyMs());
        
        streamStatus.setRecordsExportedTimestamp(finishedTimestamp.toEpochMilli());
        
        // Finish time is 1.5 seconds behind average timestamp and 5.0 seconds behind oldest timestamp
        // Therefore:
        //   throughput = 55 records / 1.5 sec = ~37
        //   max latency = 5s
        //   avg latency = 1.5s
        assertEquals(1500, streamStatus.getAverageLatencyMs());
        assertEquals(5000, streamStatus.getMaxLatencyMs());
        assertEquals(37, streamStatus.getThroughput());
        
        Instant nextOldestTimestamp = oldestTimestamp.minusSeconds(1);
        Instant nextAverageTimestamp = finishedTimestamp.plusMillis(2500);
        Instant nextFinishedTimestamp = finishedTimestamp.plusMillis(3000);
        long nextRecordsExported = 1000;
        
        streamStatus.updateLatencyStats(worker, nextOldestTimestamp.toEpochMilli(), nextAverageTimestamp.toEpochMilli(), 
                nextRecordsExported);
        // Check that stats haven't changed yet
        assertEquals(1500, streamStatus.getAverageLatencyMs());
        assertEquals(5000, streamStatus.getMaxLatencyMs());
        assertEquals(37, streamStatus.getThroughput());
        
        streamStatus.setRecordsExportedTimestamp(nextFinishedTimestamp.toEpochMilli());
        
        // Finish time is .5 seconds behind average timestamp and 9s behind oldest timestamp
        // Therefore:
        //   throughput = 1000 / .5 = 2000
        //   max latency = 9s
        //   avg latency = .5s
        
        // Overall stream stats:
        //   Throughput: previous = 37recs/sec for 55 records
        //   New throughput = ((37*55) + (2000*1000)) / 1055 = ~1897.66 = 1898
        //   New latency = ((1.5*55) + (.5*1000)) / 1055 = .5521 sec = 552ms
        assertEquals(9000, streamStatus.getMaxLatencyMs());
        assertEquals(1898, streamStatus.getThroughput());
        assertEquals(552, streamStatus.getAverageLatencyMs());
    }
    
    @Test
    void testStatsAreUpdatedAfterAnIngestOccursWithMultipleWorkers() {
        StreamStatus streamStatus = new StreamStatus();
        String worker1 = "worker1";
        Instant oldestTimestampWorker1 = Instant.ofEpochMilli(1631725943000L);
        Instant averageTimestampWorker1 = oldestTimestampWorker1.plusMillis(3500);
        long recordsExportedWorker1 = 55;
        
        String worker2 = "worker2";
        Instant oldestTimestampWorker2 = oldestTimestampWorker1.plusMillis(500);
        Instant averageTimestampWorker2 = oldestTimestampWorker1.plusMillis(4000);
        long recordsExportedWorker2 = 800;

        streamStatus.updateLatencyStats(worker1, oldestTimestampWorker1.toEpochMilli(), 
                averageTimestampWorker1.toEpochMilli(), recordsExportedWorker1);
        streamStatus.updateLatencyStats(worker2, oldestTimestampWorker2.toEpochMilli(),
                averageTimestampWorker2.toEpochMilli(), recordsExportedWorker2);
        
        assertEquals(0, streamStatus.getThroughput());
        assertEquals(0, streamStatus.getAverageLatencyMs());
        assertEquals(0, streamStatus.getMaxLatencyMs());

        Instant finishedTimestamp = averageTimestampWorker1.plusMillis(1500);
        streamStatus.setRecordsExportedTimestamp(finishedTimestamp.toEpochMilli());
        
        // Worker 1:
        // Throughput = 55 / 1.5s = 36.667
        // Avg Latency = 1.5s, Max Latency = 5s
        // Worker 2:
        // Throughput = 800 / 1s = 800
        // Avg Latency = 1s, Max Latency = 4.5s
        // Stream stats:
        // Throughput = ((37*55) + (800*800)) / 855 = 750.91
        // Avg Latency = ((1.5*55) + (1*800)) / 855 = 1.0321s = 1032ms
        
        assertEquals(5000, streamStatus.getMaxLatencyMs());
        assertEquals(751, streamStatus.getThroughput());
        assertEquals(1032, streamStatus.getAverageLatencyMs());
    }
    
    @Test
    void testSetRecordsExportedTimestampDoesNotThrowExceptionWithMultipleWorkers() {
        StreamStatus streamStatus = new StreamStatus();
        String worker1 = "worker1";
        String worker2 = "worker2";
        
        Instant oldestTimestamp = Instant.ofEpochMilli(1632343441000L);
        Instant averageTimestamp = oldestTimestamp.plusSeconds(3);
        int recordsExported = 1000;
        streamStatus.updateLatencyStats(worker1, oldestTimestamp.toEpochMilli(), averageTimestamp.toEpochMilli(), 
                recordsExported);
        streamStatus.updateLatencyStats(worker2, oldestTimestamp.toEpochMilli(), averageTimestamp.toEpochMilli(), 
                recordsExported);
        
        Instant finishedTimestamp = averageTimestamp.plusSeconds(2);
        streamStatus.setRecordsExportedTimestamp(finishedTimestamp.toEpochMilli());
        
        // Run another export where one worker doesn't transfer records and verify an NPE isn't thrown
        streamStatus.updateLatencyStats(worker1, oldestTimestamp.toEpochMilli(), averageTimestamp.toEpochMilli(), 
                500);
        
        assertDoesNotThrow(() -> streamStatus.setRecordsExportedTimestamp(finishedTimestamp.toEpochMilli()));
    }

}
