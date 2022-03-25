package com.teradata.streams.sitecoordinator;

import com.teradata.streams.mocks.utils.SimpleHttpUtil;
import com.teradata.streams.mocks.MockJdbcConnectionProvider;
import com.teradata.streams.mocks.MockitoConnectionProvider;
import com.teradata.streams.sitecoordinator.services.DBConnectionPool;
import com.teradata.streams.common.DBConnectionProvider;
import com.teradata.streams.sitecoordinator.services.impl.DatabaseConnectionPoolImpl;
import com.teradata.streams.sitecoordinator.services.impl.JdbcConnectionProvider;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Primary;
import org.springframework.core.env.Environment;

import java.net.http.HttpClient;

@Configuration
public class DBConnectionProviderConfig {

    /**
     * Conditionally initialize DBConnectionProvider. In a production setup
     * JdbcConnectionProvider will be initialized
     * {site-coordinator.connection.provider=jdbc} property is set
     * @return
     */
    @Primary
    @Bean(name = "jdbcConnectionProvider")
    @ConditionalOnProperty(prefix = "site-coordinator.connection", name = "provider", havingValue = "real")
    public DBConnectionProvider jdbcConnectionProvider() {
        return new JdbcConnectionProvider();
    }

    /**
     * Conditionally initialize DBConnectionProvider. In a local setup
     * MockJdbcConnectionProvider will be initialized
     * {site-coordinator.connection.provider=mock} property is set
     * @return
     */
    @Bean(name = "mockJdbcConnectionProvider")
    @ConditionalOnProperty(prefix = "site-coordinator.connection", name = "provider", havingValue = "mock")
    public DBConnectionProvider mockJdbcConnectionProvider(HttpClient client, Environment env) {
        SimpleHttpUtil simpleHttpUtil = new SimpleHttpUtil(client);
        return new MockJdbcConnectionProvider(simpleHttpUtil, env);
    }


    @Bean(name = "mockitoConnectionProvider")
    @ConditionalOnProperty(prefix = "site-coordinator.connection", name = "provider", havingValue = "mock")
    public DBConnectionProvider mockitoConnectionProvider() {
        return new MockitoConnectionProvider();
    }

    @Bean(name = "connectionPool")
    @ConditionalOnProperty(prefix = "site-coordinator.connection", name = "provider", havingValue = "real")
    public DBConnectionPool connectionPool(MeterRegistry meterRegistry, Environment env) {
        return new DatabaseConnectionPoolImpl(meterRegistry, jdbcConnectionProvider(), env);
    }

    @Bean(name = "mockDbConnectionPool")
    @ConditionalOnProperty(prefix = "site-coordinator.connection", name = "provider", havingValue = "mock")
    public DBConnectionPool mockDBConnectionPool(MeterRegistry meterRegistry, HttpClient client, Environment env) {
        return new DatabaseConnectionPoolImpl(meterRegistry, mockJdbcConnectionProvider(client, env), env);
    }


    @Bean(name = "mockitoConnectionProvider")
    @ConditionalOnProperty(prefix = "site-coordinator.connection", name = "provider", havingValue = "mock")
    public DBConnectionPool mockitoDBConnectionPool(MeterRegistry meterRegistry, Environment env) {
        return new DatabaseConnectionPoolImpl(meterRegistry, mockitoConnectionProvider(), env);
    }
}
