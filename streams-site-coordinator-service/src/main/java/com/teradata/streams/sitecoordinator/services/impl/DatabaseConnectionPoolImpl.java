package com.teradata.streams.sitecoordinator.services.impl;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import com.github.benmanes.caffeine.cache.RemovalCause;
import com.teradata.streams.common.DBConnectionProvider;
import com.teradata.streams.sitecoordinator.dto.stream.TeradataConnectionConfDTO;
import com.teradata.streams.sitecoordinator.exceptions.DBPoolConnectionLimitException;
import com.teradata.streams.sitecoordinator.exceptions.InvalidConnectionStateException;
import com.teradata.streams.sitecoordinator.models.Stream;
import com.teradata.streams.sitecoordinator.services.DBConnectionPool;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Tags;
import io.micrometer.core.instrument.binder.cache.CaffeineCacheMetrics;
import org.apache.commons.lang3.NotImplementedException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.core.env.Environment;

import javax.annotation.PostConstruct;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.locks.ReentrantLock;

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

    private int connectionTimeToLiveMinutes;

    private int maxConnectionsToPoolCount;
    
    private final MeterRegistry meterRegistry;

    private ReentrantLock connectionLock;

    private volatile int connectionCounter;

    private DBConnectionProvider connectionProvider;

    public DatabaseConnectionPoolImpl(MeterRegistry meterRegistry, DBConnectionProvider connectionProvider, Environment env) {
        this.meterRegistry = meterRegistry;
        this.connectionCounter = 0;
        this.connectionProvider = connectionProvider;
        this.connectionLock = new ReentrantLock(true);
        this.connectionTimeToLiveMinutes = Integer.parseInt(env.getProperty("site-coordinator.stream.db.connectionTimeToLiveMinutes", "5"));
        this.maxConnectionsToPoolCount = Integer.parseInt(env.getProperty("site-coordinator.stream.db.maxConnectionsToPoolCount", "20"));
        init();
    }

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
                .recordStats()
                .build();
        new CaffeineCacheMetrics(connectionByStreamIdMap, "connection.by.stream.id.cache", Tags.empty())
                .bindTo(meterRegistry);
    }

    @Override
    public Connection getJDBCConnection(Stream stream) throws SQLException, InvalidConnectionStateException, DBPoolConnectionLimitException {
        Connection connection;
        String streamId = stream.getId();
        logger.debug("getJDBCConnection() begin - streamId: {}", streamId);
        StreamConnection streamConnection = this.connectionByStreamIdMap.getIfPresent(streamId);
        if (streamConnection != null) {
            connection = streamConnection.getConnectionAndMarkInUse();
            connection.isValid(5);// Validate connection with 5 sec timeout
            logger.debug("getJDBCConnection() returning cached connection- streamId: {}", streamId);
            connectionLock.lock();
            connectionCounter++;
            connectionLock.unlock();
            return connection;
        }

        try {
            connectionLock.lock();
            if(connectionCounter == maxConnectionsToPoolCount) {
                throw new DBPoolConnectionLimitException("Connection limit reached, connections in use:" + connectionCounter);
            }
            connection = this.getFreshJDBCConnection(streamId, stream.getDatabaseConnectionConf());
            connectionCounter++;
            logger.debug("Acquired connection, connection count:{}, {}", connectionCounter, streamId);
            streamConnection = new StreamConnection(connection);
            connectionByStreamIdMap.put(streamId, streamConnection);
            logger.debug("getJDBCConnection() returning new connection - streamId: {}", streamId);
            return streamConnection.getConnectionAndMarkInUse();
        } finally {
            connectionLock.unlock();
        }
    }

    @Override
    public Connection getFreshJDBCConnection(String streamId, TeradataConnectionConfDTO teradataConnectionConfDTO) throws SQLException {
        Connection connection = createJDBCConnection(streamId, teradataConnectionConfDTO);
        logger.debug("getJDBCConnection() returning new connection streamId: {}", streamId);
        return connection;
    }

    private Connection createJDBCConnection(String streamId, TeradataConnectionConfDTO teradataConnectionConfDTO) throws SQLException {
        logger.debug("Begin getJDBCConnection() streamId: {}", streamId);
        Map<String, String> properties = new HashMap<>(teradataConnectionConfDTO.getExtraConnectionProperties());

        if (!teradataConnectionConfDTO.getLogmech().equalsIgnoreCase("td2")) {
            logger.warn("Unsupported LOGMECH for Teradata Connection - streamId: {}, logmech: {}", streamId, teradataConnectionConfDTO.getLogmech());
            throw new NotImplementedException("Unsupported LOGMECH for Teradata Connection " + teradataConnectionConfDTO.getLogmech());
        }

        try {
            Class.forName("com.teradata.jdbc.TeraDriver"); //Load Teradata JDBC driver
        } catch (ClassNotFoundException e) {
            throw new RuntimeException("Teradata JDBC Driver not found", e);
        }
        String url = "jdbc:teradata://" + teradataConnectionConfDTO.getHost() + "/";
        url += "ENCRYPTDATA=ON,";
        // @TODO - Figure where to insert Port

        if (teradataConnectionConfDTO.getLogmech().equalsIgnoreCase("jwt")) {
            String jwt = properties.getOrDefault("jwt", null);
            assert jwt != null : "TDConnection - logmech = jwt but TD->connectionProperties->jwt value not specified";
            logger.trace("JWT logmech");
            url += "LOGMECH=JWT,LOGDATA=token=" + jwt;
        } else if (teradataConnectionConfDTO.getLogmech().equalsIgnoreCase("ldap")) {
            logger.trace("LDAP logmech");
            url += "LOGMECH=LDAP";
        } else {
            logger.trace("TD2 logmech");
        }

        logger.debug("Attempting to connect to database - streamId: {}", streamId);
        Connection connection;
        if (teradataConnectionConfDTO.getLogmech().equalsIgnoreCase("jwt")) {
            //TODO : set a connection timeout
            connection = connectionProvider.getConnection(url);
        } else {
            connection = connectionProvider.getConnection(url,
                    teradataConnectionConfDTO.getUsername(),
                    teradataConnectionConfDTO.getPassword());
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
                logger.warn("release() - connection already removed from cache, streamId: {}", stream.getId());
            } catch (SQLException e) {
               logger.warn("release() - connection close error, streamId: {}", stream.getId(), e);
            }
        }
        connectionLock.lock();
        connectionCounter--;
        connectionLock.unlock();
        logger.debug("Released connection, connection count:{}, {}", connectionCounter, stream.getId());
    }
}
