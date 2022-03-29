package com.teradata.streams.sitecoordinator;

import com.teradata.streams.sitecoordinator.services.DatabaseIngestScheduler;
import com.teradata.streams.sitecoordinator.services.scheduler.DatabaseIngestSchedulerImpl;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Primary;
import org.springframework.core.env.Environment;

import java.net.http.HttpClient;

@Configuration
public class DatabaseIngestSchedulerConfig {

    @Autowired
    private DBConnectionProviderConfig dbConnectionProviderConfig;

    @Bean(name = "databaseIngestScheduler")
    @ConditionalOnProperty(prefix = "site-coordinator.connection", name = "provider", havingValue = "real")
    public DatabaseIngestScheduler databaseIngestScheduler(MeterRegistry meterRegistry, Environment env) {
        return new DatabaseIngestSchedulerImpl(dbConnectionProviderConfig.connectionPool(meterRegistry, env),
                meterRegistry, env);
    }

    @Bean(name = "mockDatabaseIngestScheduler")
    @ConditionalOnProperty(prefix = "site-coordinator.connection", name = "provider", havingValue = "mock")
    public DatabaseIngestScheduler mockDatabaseIngestScheduler(MeterRegistry meterRegistry, HttpClient client, Environment env) {
        return new DatabaseIngestSchedulerImpl(dbConnectionProviderConfig.mockDBConnectionPool(meterRegistry, client, env),
                meterRegistry, env);
    }
}
