package com.teradata.streams.sitecoordinator.constants;

/**
 * Provides customer end-user friendly error message templates
 */
public class ErrorMessageTemplates {

    private ErrorMessageTemplates() {
    }

    public static final String UNKNOWN_ERROR_MESSAGE = "Something went wrong with Stream {0}, we are proactively "
            + "looking into the issue.  Please try again at a later time.";
    public static final String UNKNOWN_RUNTIME_ERROR_MESSAGE = "Something went wrong with Stream {0}, we are looking "
            + "into what happened. Please try starting the stream again as that may resolve the issue{1}.";
    public static final String UNKNOWN_INGEST_ERROR_MESSAGE = "Stream {0} experienced an issue while ingesting data.Error: {1} ."
            + "Please try again at a later time.";
    public static final String ASSUME_ROLE_ERROR_MESSAGE = "There was an error in assuming the role - {0}. "
            + "Please verify that the role exists and has a trust relationship established with the Teradata account.";
    public static final String DISK_FULL_ERROR_MESSAGE = "Stream {0} experienced an error due to a lack of space "
            + "in the target database. Please start the stream again once you have addressed this issue.";
    public static final String KINESIS_STREAM_NOT_FOUND_ERROR_MESSAGE = "Kinesis stream {0} was not found in {1} region. "
            + "Please check the name and try again.";
    public static final String KINESIS_STREAM_NOT_ACTIVE_ERROR_MESSAGE = "Kinesis stream - {0} in {1} region is {2} and "
            + " is not ACTIVE. Please try again once the stream is ACTIVE.";
    public static final String TERADATA_DATABASE_CONNECTION_ERROR_MESSAGE = "Please ensure the database connection details "
            + "are accurate and read/write access is granted for the desired database {0} and table {1}.";
    public static final String TERADATA_DATABASE_TRANSFORMATION_RULES_ERROR_MESSAGE = "Unable to verify the provided "
            + "Transformation Rules against the {0} table definition, Details: \n {1}.";
    public static final String TERADATA_DATABASE_ERROR_TABLE_SCHEMA_ERROR_MESSAGE = "The specified error table {0} does "
            + "not match the required error table definition.";
    public static final String TERADATA_DATABASE_FOREIGN_SERVER_ERROR_MESSAGE = "The user does not have read access to the "
            +"streaming Foreign Server {0}.";
    public static final String KAFKA_TOPIC_NOT_FOUND_ERROR_MESSAGE = "Kafka topic {0} was not found. Please check the "
            + " name and try again.";
    public static final String KAFKA_TOPIC_CREDENTIALS_ERROR_MESSAGE = "Kafka topic lookup failed due to an "
            + "authentication/authorization error. Please ensure the system credentials allow read access to {0} topic.";
    public static final String KAFKA_LIST_TOPICS_CREDENTIALS_ERROR_MESSAGE = "Get topics failed due to an "
            + "authentication/authorization error. Please ensure the system credentials allow read access to the Kafka cluster.";
    public static final String KAFKA_LIST_TOPICS_CONNECTION_ERROR_MESSAGE = "Get topics failed due to a connection error. "
            + "Please ensure the Kafka cluster is accessible and the Kafka system details are accurrate.";
    public static final String STREAM_STATE_ERROR = "Stream - {0} is already in {1} state.";
}
