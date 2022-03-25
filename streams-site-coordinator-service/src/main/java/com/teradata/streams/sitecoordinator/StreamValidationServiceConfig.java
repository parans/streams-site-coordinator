package com.teradata.streams.sitecoordinator;

import com.teradata.streams.sitecoordinator.services.StreamValidation;
import com.teradata.streams.sitecoordinator.services.SystemMetadataService;
import com.teradata.streams.sitecoordinator.services.factories.EventStreamingSystemServiceFactory;
import com.teradata.streams.sitecoordinator.services.impl.StreamValidationService;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Primary;
import org.springframework.core.env.Environment;

@Configuration
public class StreamValidationServiceConfig {

    @Autowired
    DBConnectionProviderConfig dbConnectionProviderConfig;

    /**
     * Conditionally initialize StreamValidation. In a production setup
     * StreamValidationService will be initialized based on connection provider config
     * {site-coordinator.connection.provider=real} property is set
     * @return
     */
    @Bean(name = "streamValidationService")
    @ConditionalOnProperty(prefix = "site-coordinator.connection", name = "provider", havingValue = "real")
    public StreamValidation streamValidationService(MeterRegistry meterRegistry,
                                                    EventStreamingSystemServiceFactory eventStreamingSystemServiceFactory,
                                                    SystemMetadataService systemMetadataService,
                                                    Environment env) {
        return new StreamValidationService(dbConnectionProviderConfig.connectionPool(meterRegistry, env),
                eventStreamingSystemServiceFactory,
                systemMetadataService, env);
    }

    @Bean(name = "mockStreamValidationService")
    @ConditionalOnProperty(prefix = "site-coordinator.connection", name = "provider", havingValue = "mock")
    public StreamValidation mockStreamValidationService(MeterRegistry meterRegistry,
                                                        EventStreamingSystemServiceFactory eventStreamingSystemServiceFactory,
                                                        SystemMetadataService systemMetadataService,
                                                        Environment env) {
        return new StreamValidationService(dbConnectionProviderConfig.mockitoDBConnectionPool(meterRegistry, env),
                eventStreamingSystemServiceFactory,
                systemMetadataService, env);
    }
}
