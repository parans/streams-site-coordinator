package com.teradata.streams.sitecoordinator.services.impl;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import com.github.benmanes.caffeine.cache.RemovalCause;
import com.teradata.streams.sitecoordinator.dto.stream.TeradataConnectionConfDTO;
import com.teradata.streams.sitecoordinator.exceptions.InvalidConfigException;
import com.teradata.streams.sitecoordinator.exceptions.InvalidConnectionStateException;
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
import java.util.concurrent.atomic.AtomicBoolean;

@Service
public class DatabaseConnectionPoolImpl implements DBConnectionPool {
    
    private  static  final Logger logger = LoggerFactory.getLogger(DatabaseConnectionPoolImpl.class);
    
    /**
     * Wrapper over a Connection. The wrapper marks the connnection 
     * as busy or free to use
     *
     */
    private class StreamConnection {

        private Connection connection;

        private AtomicBoolean inUse;

        public StreamConnection(Connection connection) {
            this.connection = connection;
            this.inUse = new AtomicBoolean(false);
        }

        Connection getConnectionAndMarkInUse() throws InvalidConnectionStateException {
            if (!inUse.compareAndSet(false, true)) {
                throw new InvalidConnectionStateException("Connection is busy");
            }
            return this.connection;
        }

        void markNotBusy() {
            inUse.set(false);
        }
    }

    private Cache<String, StreamConnection> connectionByStreamIdMap;

    @Value("${site-coordinator.stream.db.connectionTimeToLiveMinutes:5}")
    private int connectionTimeToLiveMinutes;
    @Value("${site-coordinator.stream.db.maxConnectionsToPoolCount:20}")
    private int maxConnectionsToPoolCount;

    @PostConstruct
    private void init() {
        connectionByStreamIdMap = Caffeine.newBuilder()
                .maximumSize(maxConnectionsToPoolCount) // Maximum 20 active connections
                .expireAfterAccess(connectionTimeToLiveMinutes, TimeUnit.MINUTES)
                .removalListener((String streamId, StreamConnection connection, RemovalCause cause) -> {
                            if (connection != null) {
                                try {
                                    connection.getConnectionAndMarkInUse().close();
                                    logger.info("Closed a previous connection for streamId: {}", streamId);
                                } catch (InvalidConnectionStateException e) {
                                    //Ignore
                                    logger.warn("Connection not released, streamId: {}", streamId);
                                } catch (SQLException sqle) {
                                    logger.warn("SQLException while closing connection for streamId: {}", streamId, sqle);
                                }
                            }
                        }
                )
                .build();

    }

    @Override
    public Connection getJDBCConnection(Stream stream) throws Exception {
        Connection connection = null;
        String streamId = stream.getId();
        logger.debug("getJDBCConnection() begin - streamId: {}", streamId);
        StreamConnection streamConnection = this.connectionByStreamIdMap.getIfPresent(streamId);
        if (streamConnection != null) {
            try {
                connection = streamConnection.getConnectionAndMarkInUse();
                connection.isValid(5);// Validate connection with 5 sec timeout
                logger.debug("getJDBCConnection() returning cached connection- streamId: {}", streamId);
                return connection;
            } catch (InvalidConnectionStateException ex) {
                logger.info("getJDBCConnection() Pooled connection is in use - streamId: {}", streamId);
                throw ex;
            } catch (Exception ex) {
                logger.info("getJDBCConnection() Pooled connection is invalid .. creating new - streamId: {}", streamId);
                this.connectionByStreamIdMap.invalidate(streamId);
            }
        }
        connection = getFreshJDBCConnection(streamId, stream.getDatabaseConnectionConf());
        streamConnection = new StreamConnection(connection);
        connectionByStreamIdMap.put(streamId, new StreamConnection(connection));
        logger.debug("getJDBCConnection() returning new connection - streamId: {}", streamId);
        return streamConnection.getConnectionAndMarkInUse();
    }

    @Override
    public Connection getFreshJDBCConnection(String streamId, TeradataConnectionConfDTO teradataConnectionConfDTO) throws Exception {
        Connection connection = createJDBCConnection(streamId, teradataConnectionConfDTO);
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
                //TODO : set a connection timeout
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

    @Override
    public void release(Stream stream, Connection connection) {
        StreamConnection streamConnection = this.connectionByStreamIdMap.getIfPresent(stream.getId());
        if (streamConnection != null) {
            streamConnection.markNotBusy();
        } else {
            try {
                connection.close();
                logger.warn("release() - connection already removed from cache, streamId:{}", stream.getId());
            } catch (SQLException e) {
               logger.warn("release() - connection close error, streamId:{}", stream.getId(), e);
            }
        }
    }
}
