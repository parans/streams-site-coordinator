package com.teradata.streams.sitecoordinator.models;

import com.teradata.streams.sitecoordinator.ApplicationLauncher;
import com.teradata.streams.sitecoordinator.services.DataIngestQueryManager;
import com.teradata.streams.sitecoordinator.util.BeanUtil;
import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.ActiveProfiles;

import static org.junit.jupiter.api.Assertions.assertNotNull;

@ActiveProfiles("test")
@SpringBootTest(classes = ApplicationLauncher.class)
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
