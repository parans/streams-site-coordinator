package com.teradata.streams.mocks;

import org.mockito.Mockito;

import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.function.Function;

/**
 * This class returns mocks for java.sql ResultSet
 * Mocks have to be created based on particular test cases
 * This class initializes mocks for standard test cases related to
 * RecordBatchTuning feature.
 */
public class MockResultSetStandardTable implements Function<String, PreparedStatement> {
    @Override
    public PreparedStatement apply(String tableName) {
        PreparedStatement helpPreparedStatement = Mockito.mock(PreparedStatement.class);
        ResultSet helpResultSet = Mockito.mock(ResultSet.class);
        try {
            Mockito.when(helpResultSet.getString("")).thenReturn("event", "event1", "event2",
                    "event3", "event4", "event5", "event6", "status", "pickup_datetime", "pass_cnt",
                    "id", "msg_body", "store", "fare_amount", "dropoff_datetime", "vendor_id");
            Mockito.when(helpResultSet.getString("Nullable")).thenReturn("Y", "Y", "Y", "Y",
                    "Y", "Y", "Y", "Y", "Y", "Y", "Y", "Y", "Y", "Y", "Y");
            Mockito.when(helpResultSet.getString("Type")).thenReturn("CV", "CV", "CV", "CV",
                    "CV", "CV", "CV", "CV", "TS", "I8", "I", "CV", "CF", "D", "TS", "I");

            Mockito.when(helpResultSet.getInt("Decimal Total Digits")).thenReturn(null, null, null,
                    null, null, null, null, null, null, null, null, null,
                    null, null, null, 18, null, null);

            Mockito.when(helpResultSet.getInt("Decimal Fractional Digits")).thenReturn(null, null, null,
                    null, null, null, null, null, 6, null, null, null, null, 10, 6, null);

            Mockito.when(helpResultSet.getInt("Max Length")).thenReturn(30000, 30000, 30000,
                    30000, 30000, 30000, 30000, 30000, 26, 8, 4, 30000, 6, 8, 26, 4);
            Mockito.when(helpPreparedStatement.executeQuery()).thenReturn(helpResultSet);
        } catch (SQLException e) {
        }
        return helpPreparedStatement;
    }
}
