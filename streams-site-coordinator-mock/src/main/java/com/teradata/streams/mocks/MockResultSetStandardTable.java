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
            Mockito.when(helpResultSet.getString("Column Name")).thenReturn("vendor_id","event", "event1", "event2");

            Mockito.when(helpResultSet.getString("Nullable")).thenReturn("Y", "Y", "Y", "Y");

            Mockito.when(helpResultSet.getString("Type")).thenReturn("I","CV", "CV", "CV");

            Mockito.when(helpResultSet.getInt("Char Type")).thenReturn(0, 1, 1, 1);

            Mockito.when(helpResultSet.getInt("Decimal Total Digits")).thenReturn(0, 0, 0, 0);

            Mockito.when(helpResultSet.getInt("Decimal Fractional Digits")).thenReturn(0, 0, 0, 0);

            Mockito.when(helpResultSet.getInt("Max Length")).thenReturn(4,30000, 30000, 30000);

            Mockito.when(helpResultSet.next()).thenReturn(true, true, true, true, false);

            Mockito.when(helpPreparedStatement.executeQuery()).thenReturn(helpResultSet);
        } catch (SQLException e) {
        }
        return helpPreparedStatement;
    }
}
