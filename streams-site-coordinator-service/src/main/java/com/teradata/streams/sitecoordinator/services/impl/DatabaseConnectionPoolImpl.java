package com.teradata.streams.sitecoordinator.services.impl;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import com.github.benmanes.caffeine.cache.RemovalCause;
import com.teradata.streams.sitecoordinator.dto.stream.TeradataConnectionConfDTO;
import com.teradata.streams.sitecoordinator.exceptions.InvalidConfigException;
import com.teradata.streams.sitecoordinator.models.Stream;
import com.teradata.streams.sitecoordinator.services.DBConnectionPool;
import org.apache.commons.lang3.NotImplementedException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import javax.annotation.PostConstruct;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.TimeUnit;

@Service
public class DatabaseConnectionPoolImpl implements DBConnectionPool {
    private  static  final Logger logger = LoggerFactory.getLogger(DatabaseConnectionPoolImpl.class);

    private Cache<String, Connection> connectionByStreamIdMap;

    @Value("${site-coordinator.stream.db.connectionTimeToLiveMinutes:5}")
    private int connectionTimeToLiveMinutes;
    @Value("${site-coordinator.stream.db.maxConnectionsToPoolCount:20}")
    private int maxConnectionsToPoolCount;

    @PostConstruct
    private void init() {
        connectionByStreamIdMap = Caffeine.newBuilder()
                .maximumSize(maxConnectionsToPoolCount) // Maximum 20 active connections
                .expireAfterAccess(connectionTimeToLiveMinutes, TimeUnit.MINUTES)
                .removalListener((String steramId, Connection connection, RemovalCause cause) -> {
                            if (connection != null) {
                                try {
                                    connection.close();
                                    logger.info("Closed a previous connection for streamId: {}", steramId);
                                } catch (Throwable t) {
                                    //Ignore
                                }
                            }
                        }
                )
                .build();

    }

    @Override
    public Connection getJDBCConnection(Stream stream) throws Exception {
        String streamId = stream.getId();
        logger.debug("getJDBCConnection() begin - streamId: {}", streamId);
        Connection connection = this.connectionByStreamIdMap.getIfPresent(streamId);
        if (connection != null) {
            try {
                connection.isValid(5);// Validate connection with 5 sec timeout
                logger.debug("getJDBCConnection() returning cached connection- streamId: {}", streamId);
                return connection;
            } catch (Exception ex) {
                logger.info("getJDBCConnection() Pooled connection is invalid .. creating new - streamId: {}", streamId);
                this.connectionByStreamIdMap.invalidate(streamId);
            }
        }
        connection = getFreshJDBCConnection(streamId, stream.getDatabaseConnectionConf());
        connectionByStreamIdMap.put(streamId, connection);
        logger.debug("getJDBCConnection() returning new connection - streamId: {}", streamId);
        return connection;
    }

    Connection getFreshJDBCConnection(String streamId, TeradataConnectionConfDTO teradataConnectionConfDTO) throws Exception {
        Connection connection = createJDBCConnection(streamId, teradataConnectionConfDTO);
        connectionByStreamIdMap.put(streamId, connection);
        logger.debug("getJDBCConnection() returning new connection streamId: {}", streamId);
        return connection;
    }

    private Connection createJDBCConnection(String streamId, TeradataConnectionConfDTO teradataConnectionConfDTO) throws Exception {
        logger.debug("Begin getJDBCConnection() streamId: {}", streamId);
        Map<String, String> properties = new HashMap<>(teradataConnectionConfDTO.getExtraConnectionProperties());

        if (!teradataConnectionConfDTO.getLogmech().equalsIgnoreCase("td2")) {
            logger.warn("Unsupported LOGMECH for Teradata Connection " + teradataConnectionConfDTO.getLogmech());
            throw new NotImplementedException("Unsupported LOGMECH for Teradata Connection " + teradataConnectionConfDTO.getLogmech());
        }

        try {
            Class.forName("com.teradata.jdbc.TeraDriver"); //Load Teradata JDBC driver
        } catch (ClassNotFoundException e) {
            logger.error("Unable to load Teradata JDBC Driver", e);
            throw new Exception(e);
        }
        String url = "jdbc:teradata://" + teradataConnectionConfDTO.getHost();
        // @TODO - Figure where to insert Port

        if (teradataConnectionConfDTO.getLogmech().equalsIgnoreCase("jwt")) {
            String jwt = properties.getOrDefault("jwt", null);
            assert jwt != null : "TDConnection - logmech = jwt but TD->connectionProperties->jwt value not specified";
            logger.info("JWT logmech");
            url += "/LOGMECH=JWT,LOGDATA=token=" + jwt;
        } else if (teradataConnectionConfDTO.getLogmech().equalsIgnoreCase("ldap")) {
            logger.info("LDAP logmech");
            url += "/LOGMECH=LDAP";
        } else {
            logger.info("TD2 logmech");
        }

        logger.info("Attempting to connect to database.");
        Connection connection;
        if (teradataConnectionConfDTO.getLogmech().equalsIgnoreCase("jwt")) {
            try {
                connection = DriverManager.getConnection(url);
            } catch (SQLException sqlException) {
                throw new InvalidConfigException("Could not Connect to Destination DB", sqlException);
            }
        } else {
            try {
                connection = DriverManager.getConnection(url,
                        teradataConnectionConfDTO.getUsername(),
                        teradataConnectionConfDTO.getPassword());
            } catch (SQLException sqlException) {
                throw new InvalidConfigException("Could not Connect to Destination DB", sqlException);
            }
        }
        return connection;
    }
}
