package com.teradata.streams.sitecoordinator.models;

import com.teradata.streams.sitecoordinator.util.SqlTypeUtil;
import org.junit.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;

public class SqlTypeUtilTests {

    @Test
    public void testSqlTypeUtil() {
        assertEquals( 0, SqlTypeUtil.SqlTypeReference.BLOB.getMaxLength());
        assertEquals(0, SqlTypeUtil.SqlTypeReference.VARCHAR.getMaxLength());
        assertEquals(0, SqlTypeUtil.SqlTypeReference.TIMESTAMP.getMaxLength());
        assertEquals("BLOB", SqlTypeUtil.SqlTypeReference.BLOB.getType());
    }
}
