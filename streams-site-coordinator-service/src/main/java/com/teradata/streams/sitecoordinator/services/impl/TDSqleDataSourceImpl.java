package com.teradata.streams.sitecoordinator.services.impl;

import com.teradata.streams.common.DBConnectionProvider;
import com.teradata.streams.sitecoordinator.dto.stream.TeradataConnectionConfDTO;
import com.teradata.streams.sitecoordinator.services.TDSqleDataSource;
import org.apache.commons.lang3.NotImplementedException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

import java.sql.Connection;
import java.sql.SQLException;
import java.text.MessageFormat;
import java.time.Duration;
import java.time.Instant;


public class TDSqleDataSourceImpl implements TDSqleDataSource {
    private static final Logger logger = LoggerFactory.getLogger(TDSqleDataSourceImpl.class);
    private static final String JDBC_URL_TEMPLATE = "jdbc:teradata://%s/DBS_PORT=%s";

    private DBConnectionProvider connectionProvider;

    public TDSqleDataSourceImpl(DBConnectionProvider connectionProvider) {
        this.connectionProvider = connectionProvider;
    }

    @Override
    public Connection getFreshConnection(TeradataConnectionConfDTO teradataConnectionConfDTO)
            throws SQLException {
        logger.trace("Begin getJDBCConnection()");

        if (!"td2".equalsIgnoreCase(teradataConnectionConfDTO.getLogmech())) {
            String errorMessage = MessageFormat.format("Unsupported Login mechanism for Teradata Connection - " +
                            "logmech: {0}",
                    teradataConnectionConfDTO.getLogmech());
            logger.warn(errorMessage);
            throw new NotImplementedException(errorMessage);
        }

        String url = formJDBCUrl(teradataConnectionConfDTO);

        logger.debug("Attempting to connect to database");
        Instant startTime = Instant.now();
        Connection connection = connectionProvider.getConnection(url, teradataConnectionConfDTO.getUsername(),
                teradataConnectionConfDTO.getPassword());
        Instant endTime = Instant.now();
        logger.trace("Obtained new DB connection in: {} ms", Duration.between(startTime, endTime).toMillis());

        return connection;
    }

    private String formJDBCUrl(TeradataConnectionConfDTO teradataConnectionConfDTO) {
        String host = teradataConnectionConfDTO.getHost();
        String port = teradataConnectionConfDTO.getPort();

        String url = String.format(JDBC_URL_TEMPLATE, host, port);
        logger.trace("jdbc url: {}", url);
        return url;
    }

    @Override
    public void closeConnection(Connection connection) {
        logger.debug("closeConnection() - Trying to close JDBC connection to the TD DB");
        try {
            connection.close();
            logger.info("closeConnection() - connection is closed");
        } catch (SQLException e) {
            logger.error("closeConnection() - connection close error", e);
        }
    }
}
