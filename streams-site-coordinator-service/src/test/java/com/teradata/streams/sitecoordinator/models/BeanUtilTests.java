package com.teradata.streams.sitecoordinator.models;

import com.teradata.streams.sitecoordinator.ApplicationLauncher;
import com.teradata.streams.sitecoordinator.services.DataIngestQueryManager;
import com.teradata.streams.sitecoordinator.util.BeanUtil;
import org.junit.jupiter.api.Test;
import org.junit.runner.RunWith;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.junit4.SpringJUnit4ClassRunner;

import static org.junit.jupiter.api.Assertions.assertNotNull;

@ActiveProfiles("test")
@RunWith(SpringJUnit4ClassRunner.class)
@SpringBootTest(classes = ApplicationLauncher.class, properties = { "site-coordinator.stream.orchestrator.platform=dummy" })
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_EACH_TEST_METHOD)
public class BeanUtilTests {

    @Test
    public void testBeanUtil() {
        DataIngestQueryManager dqm = BeanUtil.getBean("dataIngestQueryManager", DataIngestQueryManager.class);
        assertNotNull(dqm);
        dqm = BeanUtil.getBean("errorIngestQueryManager", DataIngestQueryManager.class);
        assertNotNull(dqm);
    }
}
