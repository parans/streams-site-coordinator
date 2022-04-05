package com.teradata.streams.mocks;

import com.teradata.streams.common.DBConnectionProvider;
import com.teradata.streams.mocks.utils.SimpleHttpUtil;
import org.springframework.core.env.Environment;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.logging.Logger;

/**
 * Connection provider which provides MockJdbcConnection
 */
public class MockJdbcConnectionProvider implements DBConnectionProvider {

    private static Logger logger = Logger.getLogger(MockJdbcConnectionProvider.class.getName());

    SimpleHttpUtil httpUtil;

    private String mockServerUrl;

    public MockJdbcConnectionProvider(SimpleHttpUtil httpUtil, Environment env) {
        this.httpUtil = httpUtil;
        this.mockServerUrl = env.getProperty("site-coordinator.mocksqleserver.url", "http://localhost:1025/");
    }

    @Override
    public Connection getConnection(String url) throws SQLException {
        logger.info("Getting mock connection");
        return new MockJdbcConnection(httpUtil, url, mockServerUrl);
    }

    @Override
    public Connection getConnection(String url, String username, String password) throws SQLException {
        logger.info("Getting mock connection");
        return new MockJdbcConnection(httpUtil, url, username, password, mockServerUrl);
    }
}
