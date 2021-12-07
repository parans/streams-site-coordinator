package com.teradata.streams.sitecoordinator.util;

import java.sql.PreparedStatement;
import java.util.LinkedHashMap;
import java.util.Map;
import java.sql.SQLException;
import java.sql.Connection;

import com.teradata.streams.sitecoordinator.models.Stream;
import com.teradata.streams.sitecoordinator.models.StreamSourceConfig;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class QueryBandBuilder {
    private static final Logger logger = LoggerFactory.getLogger(QueryBandBuilder.class);

    // The QueryBand should contain the following information (VS: Vantage Streams)
    public static final String VS_APPLICATION    = "ApplicationName";    // VantageStreams
    public static final String VS_VERSION        = "Version";    // the version of the Site Coordinator service
    public static final String VS_STREAM_ID      = "StreamId";   // the unique identifier for the Stream
    public static final String VS_STREAM_NAME    = "StreamName"; // the user-friendly name for the Stream
    public static final String VS_SOURCE         = "Source";     // the user-friendly name for the Event Streaming system
    public static final String VS_TOPIC          = "Topic";      // the user-friendly name for the topic from the Event Streaming system

    private static final String DEFAULT_APP_NAME = "VantageStreams";

    private static final String NONE_FOR_SESSION_QUERYBAND = "SET QUERY_BAND=NONE FOR SESSION";

    /* Time to wait for query band to complete before considering it as an error */
    private int queryBandTimeoutSeconds = 20;

    private Map<String, String> pairs = new LinkedHashMap<>();

    /**
     * Default Constructor - initializes the object with common(ly used) values
     */
    public QueryBandBuilder() {
        // set immutable (stream agnostic) values
        add(VS_APPLICATION, getApplicationName());
    }

    /**
     * Constructs QueryBandBuilder using given initialization string
     * @param queryBandStr String that has QB settings specified.
     *                     Expected format is: [key=value;]+
     *                     e.g. "city=Rome;id=12345;some.key=some.value;"
     */
    public QueryBandBuilder(String queryBandStr) {
        this();
        if (queryBandStr != null && !queryBandStr.isEmpty()) {
            String[] queryBandArr = queryBandStr.split(";");
            for (int i = 0; i < queryBandArr.length; ++i) {
                String[] nvs = queryBandArr[i].split("=");
                if (nvs.length == 1) {
                    add(nvs[0], null);
                } else {
                    add(nvs[0], nvs[1]);
                }
            }
        }
    }

    /**
     * Constructs QueryBandBuilder extracting relevant information from provided Stream
     * @param stream Stream object that this QB is intended to describe
     */
    public QueryBandBuilder(Stream stream) {
        this();

        // we may want to revisit/augment this 'Kafka' specific aspects when 'Kinesis' comes online
        StreamSourceConfig streamSourceConfig = stream.getSourceConfig();
        String topic = streamSourceConfig.getTopicName();

        add(VS_STREAM_ID, stream.getId());

        // todo: consider setting VS_STREAM_NAME value, once it becomes available

        add(VS_SOURCE, streamSourceConfig.getSystemType().toString());
        add(VS_TOPIC, topic);
    }


    /**
     * Add a name-value pair to the query band string.
     * @param name
     * @param value
     */
    public QueryBandBuilder add(String name, String value) {
        String val = "";
        if (value != null) {
            val = escape(value.trim());
        }
        name = escape(name.trim());
        pairs.put(name.toLowerCase(), name + "=" + val);
        return this;
    }

    /**
     * Remove a name-value pair from the query band string.
     * @param name
     */
    public QueryBandBuilder remove(String name) {
        pairs.remove(escape(name.trim().toLowerCase()));
        return this;
    }

    /**
     * Escape the values of a Query Band to avoid SQL injection. 
     * See https://docs.teradata.com/r/76g1CuvvQlYBjb2WPIuk3g/r6tVe1IBzYUUVxIb5pGayw for more details
     *
     * @param entry the entry to escape
     * @return the value of the entry safely escaped
     */
    private static String escape(String entry) {
        return entry.replaceAll("'", "''").replaceAll("[=;\000\"]", "");
    }

    /**
     * Returns complete SQL query (that can be independently executed)
     */
    public String sqlQuery() {
        StringBuilder sb = new StringBuilder();
        sb.append("SET QUERY_BAND='");

        for (Map.Entry<String, String> qb : pairs.entrySet()) {
            sb.append(qb.getValue()).append(";");
        }
        sb.append("' FOR SESSION");

        return sb.toString();
    }

    /**
     * Method cleans (removes; sets to NONE) all previously set QB settings
     */
    public void clear(Connection connection) {
        logger.debug("Clearing query.band");
        try(PreparedStatement preparedStatement = connection.prepareStatement(NONE_FOR_SESSION_QUERYBAND)) {
            preparedStatement.executeUpdate();
        } catch (SQLException e) {
            logger.error("cannot clear query.band: {}", e);
        }
    }

    /**
     * Method applies collected (through constructor and add() calls) QB settings
     */
    public void apply(Connection connection) {
        if (!pairs.isEmpty()) {
            String queryText = sqlQuery();
            logger.debug("Setting query bands: {}", queryText);

            try(PreparedStatement preparedStatement = connection.prepareStatement(queryText)) {
                preparedStatement.setQueryTimeout(queryBandTimeoutSeconds);
                preparedStatement.executeUpdate();
            } catch (SQLException e) {
                logger.error("cannot set query.band: {}, {}", queryText, e);
            }
        }
    }

    /**
     * Method returns service name
     */
    private String getApplicationName() {
        return DEFAULT_APP_NAME;
    }
}
