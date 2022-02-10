package com.teradata.streams.sitecoordinator.ancillary;

import com.teradata.streams.sitecoordinator.ApplicationLauncher;
import com.teradata.streams.sitecoordinator.exceptions.InvalidConfigException;
import com.teradata.streams.sitecoordinator.models.StreamResource;
import com.teradata.streams.sitecoordinator.services.SiteManager;
import com.teradata.streams.sitecoordinator.utils.MockModels;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.ActiveProfiles;

import java.io.IOException;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Predicate;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;
import static org.junit.jupiter.api.Assertions.assertNotEquals;

@ActiveProfiles("test")
@SpringBootTest(classes = ApplicationLauncher.class, properties = {"site-coordinator.stream.tuner.initialDelay=10",
"site-coordinator.stream.db.maxConnectionsToPoolCount=1", "site-coordinator.site.worker.byte.buffer.queue.size=100"})
public class RecordBatchTunerServiceImplTest {

    @Autowired
    private RecordBatchTunerServiceImpl recordBatchTunerService;

    @Autowired
    private SiteManager siteManager;

    @BeforeEach
    public void setup() {
        recordBatchTunerService.shutDown();
    }

    @AfterEach
    void tearDown() {
        siteManager.getStreams().stream().forEach(stream -> siteManager.invalidateStreamAndWorkers(stream.getId()));
        recordBatchTunerService.shutDown();
    }

    @Test
    public void testIngestTaskParams() throws InterruptedException, InvalidConfigException, IOException {
        recordBatchTunerService.init();
        StreamResource sr = MockModels.getInstance().getStreamWithPlan();
        sr.setId("stream0");
        siteManager.registerStream(sr);
        sr = MockModels.getInstance().getStreamWithPlan();
        sr.setId("stream1");
        siteManager.registerStream(sr);
        for (int i=0; i<5; i++) {
            recordBatchTunerService.reportIngestStats("stream0", 8000, 80);
            recordBatchTunerService.reportIngestStats("stream0",  7000, 72);
            recordBatchTunerService.reportIngestStats("stream0", 14000, 120);
            recordBatchTunerService.reportIngestStats("stream1", 8000, 80);
            recordBatchTunerService.reportIngestStats("stream1", 15000, 100);
            recordBatchTunerService.reportIngestStats("stream1", 9000, 90);
            Thread.sleep(1000L);
        }
        Thread.sleep(40000L);
        assertNotEquals(100, recordBatchTunerService.getSuggestedBatchesPerWorker("stream0"));
        assertNotEquals(100, recordBatchTunerService.getSuggestedBatchesPerWorker("stream1"));
        assertEquals(100, recordBatchTunerService.getSuggestedBatchesPerWorker("stream2"));
    }

    @Test
    public void testIngestScaleUpParams() throws InterruptedException, InvalidConfigException, IOException {
        Map<String, Integer> suggestedBatches = recordBatchTunerService.suggestedRecordBatchesMap();
        suggestedBatches.put("stream0", 80);

        recordBatchTunerService.init();

        StreamResource sr = MockModels.getInstance().getStreamWithPlan();
        sr.setId("stream0");
        siteManager.registerStream(sr);
        sr = MockModels.getInstance().getStreamWithPlan();
        sr.setId("stream1");
        siteManager.registerStream(sr);

        for (int i=0; i<3; i++) {
            recordBatchTunerService.reportIngestStats("stream0", 2000, 80);
            recordBatchTunerService.reportIngestStats("stream0",  3000, 80);
            recordBatchTunerService.reportIngestStats("stream0", 2000, 80);
            recordBatchTunerService.reportIngestStats("stream1", 3000, 120);
            recordBatchTunerService.reportIngestStats("stream1", 2000, 100);
            recordBatchTunerService.reportIngestStats("stream1", 3000, 120);
        }
        Thread.sleep(70000L);
        assertEquals(80, recordBatchTunerService.getSuggestedBatchesPerWorker("stream0"));
    }

    @Test
    public void testTuningOneBadStream() throws InterruptedException, IOException {
        for(int i=0; i<5; i++) {
            StreamResource sr = MockModels.getInstance().getStreamWithPlan();
            sr.setId("stream" + i);
            siteManager.registerStream(sr);
        }

        for (int i=0; i<5; i++) {
            recordBatchTunerService.reportIngestStats("stream0", 900, 80);
            recordBatchTunerService.reportIngestStats("stream0",  900, 72);
            recordBatchTunerService.reportIngestStats("stream0", 900, 80);
            recordBatchTunerService.reportIngestStats("stream1", 800, 100);
            recordBatchTunerService.reportIngestStats("stream1", 900, 120);
            recordBatchTunerService.reportIngestStats("stream1", 900, 100);
            recordBatchTunerService.reportIngestStats("stream2", 1000, 100);
            recordBatchTunerService.reportIngestStats("stream3", 1500, 120);
            recordBatchTunerService.reportIngestStats("stream4", 11000, 100);
            Thread.sleep(1000L);
        }
        recordBatchTunerService.tuner();
        assertTrue(recordBatchTunerService.getSuggestedBatchesPerWorker("stream4") < 100);
    }

    @Test
    public void testEnumerateOverUtilizedStreams() {
        Map<String, RecordBatchTunerServiceImpl.StreamLatencyRecordBatchesAverage> input = new HashMap<>();
        input.put("stream0", new RecordBatchTunerServiceImpl.StreamLatencyRecordBatchesAverage("stream0", 4575, 110));
        input.put("stream1", new RecordBatchTunerServiceImpl.StreamLatencyRecordBatchesAverage("stream0", 4985, 120));
        input.put("stream2", new RecordBatchTunerServiceImpl.StreamLatencyRecordBatchesAverage("stream0", 3585, 105));

        Predicate<Long> p = val -> val > 3000;
        List<RecordBatchTunerServiceImpl.StreamLatencyRecordBatchesAverage> list = recordBatchTunerService.enumerateOverUtilizedStreams(input, p);
        assertEquals(3, list.size());
        list = recordBatchTunerService.enumerateOverUtilizedStreams(input, val -> val > 5000);
        assertEquals(0, list.size());
    }

    @Test
    public void testEnumerateUnderUtilizedStreams() {
        Map<String, RecordBatchTunerServiceImpl.StreamLatencyRecordBatchesAverage> input = new HashMap<>();
        input.put("stream0", new RecordBatchTunerServiceImpl.StreamLatencyRecordBatchesAverage("stream0", 4575, 120));
        input.put("stream1", new RecordBatchTunerServiceImpl.StreamLatencyRecordBatchesAverage("stream0", 4985, 120));
        input.put("stream2", new RecordBatchTunerServiceImpl.StreamLatencyRecordBatchesAverage("stream0", 3585, 120));

        List<RecordBatchTunerServiceImpl.StreamLatencyRecordBatchesAverage> list = recordBatchTunerService.enumerateUnderUtilizedStreams(input);
        assertEquals(0, list.size());

        Map<String, Integer> suggestedBatches = recordBatchTunerService.suggestedRecordBatchesMap();
        suggestedBatches.put("stream0", 120);
        suggestedBatches.put("stream1", 120);

        list = recordBatchTunerService.enumerateUnderUtilizedStreams(input);
        assertEquals(2, list.size());
        input.put("stream0", new RecordBatchTunerServiceImpl.StreamLatencyRecordBatchesAverage("stream0", 4575, 120));
        input.put("stream1", new RecordBatchTunerServiceImpl.StreamLatencyRecordBatchesAverage("stream0", 4985, 85));
        input.put("stream2", new RecordBatchTunerServiceImpl.StreamLatencyRecordBatchesAverage("stream0", 3585, 70));

        list = recordBatchTunerService.enumerateUnderUtilizedStreams(input);
        assertEquals(1, list.size());
    }

    @Test
    public void testSuggestedBatches() throws InvalidConfigException {
        Map<String, Integer> suggestedBatches = recordBatchTunerService.suggestedRecordBatchesMap();
        suggestedBatches.put("stream0", 120);
        suggestedBatches.put("stream1", 120);
        assertEquals(100, recordBatchTunerService.getSuggestedBatchesPerWorker("str4"));
    }

    @Test
    public void testDecreaseRecordBatches() throws IOException {
        for(int i=0; i<3; i++) {
            StreamResource sr = MockModels.getInstance().getStreamWithPlan();
            sr.setId("stream" + i);
            siteManager.registerStream(sr);
        }

        Map<String, RecordBatchTunerServiceImpl.StreamLatencyRecordBatchesAverage> input = new HashMap<>();
        input.put("stream0", new RecordBatchTunerServiceImpl.StreamLatencyRecordBatchesAverage("stream0", 5575, 120));
        input.put("stream1", new RecordBatchTunerServiceImpl.StreamLatencyRecordBatchesAverage("stream1", 5985, 120));
        input.put("stream2", new RecordBatchTunerServiceImpl.StreamLatencyRecordBatchesAverage("stream2", 4585, 120));

        Predicate<Long> p = val -> val > 3000;
        List<RecordBatchTunerServiceImpl.StreamLatencyRecordBatchesAverage> list = recordBatchTunerService.enumerateOverUtilizedStreams(input, p);
        recordBatchTunerService.decreaseRecordBatches(list, 5000L);
        assertTrue(recordBatchTunerService.getSuggestedBatchesPerWorker("stream0") < 120);
        assertTrue( recordBatchTunerService.getSuggestedBatchesPerWorker("stream1") < 120);
        assertTrue( recordBatchTunerService.getSuggestedBatchesPerWorker("stream2") < 120);
    }

    @Test
    public void testIncreaseRecordBatches() throws IOException {
        for(int i=0; i<3; i++) {
            StreamResource sr = MockModels.getInstance().getStreamWithPlan();
            sr.setId("stream" + i);
            siteManager.registerStream(sr);
        }

        Map<String, Integer> suggestedBatches = recordBatchTunerService.suggestedRecordBatchesMap();
        suggestedBatches.put("stream0", 90);
        suggestedBatches.put("stream1", 90);
        suggestedBatches.put("stream2", 90);

        Map<String, RecordBatchTunerServiceImpl.StreamLatencyRecordBatchesAverage> input = new HashMap<>();
        input.put("stream0", new RecordBatchTunerServiceImpl.StreamLatencyRecordBatchesAverage("stream0", 2575, 90));
        input.put("stream1", new RecordBatchTunerServiceImpl.StreamLatencyRecordBatchesAverage("stream1", 2985, 90));
        input.put("stream2", new RecordBatchTunerServiceImpl.StreamLatencyRecordBatchesAverage("stream2", 2585, 90));

        List<RecordBatchTunerServiceImpl.StreamLatencyRecordBatchesAverage> list = recordBatchTunerService.enumerateUnderUtilizedStreams(input);
        recordBatchTunerService.increaseRecordBatches(list, 3000L);

        assertTrue(recordBatchTunerService.getSuggestedBatchesPerWorker("stream0") > 90);
        assertTrue(recordBatchTunerService.getSuggestedBatchesPerWorker("stream1") > 90);
        assertTrue(recordBatchTunerService.getSuggestedBatchesPerWorker("stream2") > 90);


        suggestedBatches.put("stream0", 25);
        suggestedBatches.put("stream1", 30);
        suggestedBatches.put("stream2", 95);

        input.put("stream0", new RecordBatchTunerServiceImpl.StreamLatencyRecordBatchesAverage("stream0", 2575, 25));
        input.put("stream1", new RecordBatchTunerServiceImpl.StreamLatencyRecordBatchesAverage("stream1", 2985, 30));
        input.put("stream2", new RecordBatchTunerServiceImpl.StreamLatencyRecordBatchesAverage("stream2", 2585, 98));
        list = recordBatchTunerService.enumerateUnderUtilizedStreams(input);
        recordBatchTunerService.increaseRecordBatches(list, 2000L);
        assertTrue(recordBatchTunerService.getSuggestedBatchesPerWorker("stream0") > 25);
        assertTrue(recordBatchTunerService.getSuggestedBatchesPerWorker("stream1") > 30);
    }

    @Test
    public void testProcessIngestStats() throws IOException, InterruptedException {
        for(int i=0; i<2; i++) {
            StreamResource sr = MockModels.getInstance().getStreamWithPlan();
            sr.setId("stream" + i);
            siteManager.registerStream(sr);
        }

        for (int i=0; i<3; i++) {
            recordBatchTunerService.reportIngestStats("stream0", 2000, 80);
            recordBatchTunerService.reportIngestStats("stream0",  3000, 85);
            recordBatchTunerService.reportIngestStats("stream0", 2000, 90);
            recordBatchTunerService.reportIngestStats("stream1", 3000, 120);
            recordBatchTunerService.reportIngestStats("stream1", 2000, 100);
            recordBatchTunerService.reportIngestStats("stream1", 3000, 120);
            Thread.sleep(2000L);
        }
        Map<String, RecordBatchTunerServiceImpl.StreamLatencyRecordBatchesAverage> res = recordBatchTunerService.processIngestStats();
        assertEquals(85, res.get("stream0").recordBatches);
        assertEquals(113, res.get("stream1").recordBatches);
    }

    @Test
    public void testProcessIngestStatsNegative() {
        Map<String, RecordBatchTunerServiceImpl.StreamLatencyRecordBatchesAverage> res = recordBatchTunerService.processIngestStats();
        assertEquals(0, res.size());
    }

    @Test
    public void testProcessIngestStatsPruning() throws InterruptedException, IOException {
        for(int i=0; i<3; i++) {
            StreamResource sr = MockModels.getInstance().getStreamWithPlan();
            sr.setId("stream" + i);
            siteManager.registerStream(sr);
        }

        for (int i=0; i<3; i++) {
            recordBatchTunerService.reportIngestStats("stream0", 2000, 80);
            recordBatchTunerService.reportIngestStats("stream0",  3000, 85);
            recordBatchTunerService.reportIngestStats("stream0", 2000, 90);
            recordBatchTunerService.reportIngestStats("stream1", 3000, 120);
            recordBatchTunerService.reportIngestStats("stream1", 2000, 100);
            recordBatchTunerService.reportIngestStats("stream1", 3000, 120);
            Thread.sleep(2000L);
        }
        Thread.sleep(65000L);
        Map<String, RecordBatchTunerServiceImpl.StreamLatencyRecordBatchesAverage> res = recordBatchTunerService.processIngestStats();
        assertEquals(0, res.size());
    }

    @Test
    public void testInvalidStreamsCase() throws InterruptedException {
        for (int i=0; i<3; i++) {
            recordBatchTunerService.reportIngestStats("stream0", 2000, 80);
            recordBatchTunerService.reportIngestStats("stream0",  3000, 85);
            recordBatchTunerService.reportIngestStats("stream1", 2000, 100);
            recordBatchTunerService.reportIngestStats("stream1", 3000, 120);
            Thread.sleep(2000L);
        }
        recordBatchTunerService.tuner();
        assertEquals(100, recordBatchTunerService.getSuggestedBatchesPerWorker("stream0"));
    }
}