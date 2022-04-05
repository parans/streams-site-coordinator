package com.teradata.streams.sitecoordinator;

import com.teradata.streams.sitecoordinator.services.TDSqleDataSource;
import com.teradata.streams.sitecoordinator.services.impl.TDSqleDataSourceImpl;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration
public class TDSqleDataSourceConfig {
    @Autowired
    DBConnectionProviderConfig dbConnectionProviderConfig;
    /**
     * Conditionally initialize StreamValidation. In a production setup
     * StreamValidationService will be initialized based on connection provider config
     * {site-coordinator.connection.provider=real} property is set
     * @return
     */
    @Bean(name = "tdSqleDataSource")
    @ConditionalOnProperty(prefix = "site-coordinator.connection", name = "provider", havingValue = "real")
    public TDSqleDataSource tdSqleDataSource() {
        return new TDSqleDataSourceImpl(dbConnectionProviderConfig.jdbcConnectionProvider());
    }

    @Bean(name = "mockTdSqleDataSource")
    @ConditionalOnProperty(prefix = "site-coordinator.connection", name = "provider", havingValue = "mock")
    public TDSqleDataSource mockTdSqleDataSource() {
        return new TDSqleDataSourceImpl(dbConnectionProviderConfig.mockitoConnectionProvider());
    }
}
