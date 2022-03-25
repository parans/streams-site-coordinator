package com.teradata.streams.sitecoordinator;

import com.teradata.streams.sitecoordinator.ancillary.NoopRecordBatchTunerServiceImpl;
import com.teradata.streams.sitecoordinator.ancillary.RecordBatchTunerService;
import com.teradata.streams.sitecoordinator.ancillary.RecordBatchTunerServiceImpl;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Primary;

@Configuration
public class RecordBatchTunerConfig {
    /**
     * Conditionally initialize RecordBatchTunerService. This is a feature flag
     * NoopRecordBathTunerServiceImpl will be initialized
     * {site-coordinator.stream.recordbatch.tuner.enabled=false} property is set
     * @return
     */
    @Bean(name = "noopRecordBatchTunerService")
    @ConditionalOnProperty(prefix = "site-coordinator.stream.recordbatch.tuner", name = "enabled", havingValue = "false")
    public RecordBatchTunerService noopRecordBatchTunerService() {
        return new NoopRecordBatchTunerServiceImpl();
    }

    /**
     * Conditionally initialize RecordBatchTunerService. This is a feature flag
     * RecordBatchTunerServiceImpl will be initialized
     * {site-coordinator.stream.recordbatch.tuner.enabled=true} property is set
     * @return
     */
    @Primary
    @Bean(name = "recordBatchTunerService")
    @ConditionalOnProperty(prefix = "site-coordinator.stream.recordbatch.tuner", name = "enabled", havingValue = "true")
    public RecordBatchTunerService recordBatchTunerService() {
        return new RecordBatchTunerServiceImpl();
    }
}
