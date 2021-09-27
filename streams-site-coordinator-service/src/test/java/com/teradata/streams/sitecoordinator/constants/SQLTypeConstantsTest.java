package com.teradata.streams.sitecoordinator.constants;

import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.time.*;

import static org.junit.jupiter.api.Assertions.*;

public class SQLTypeConstantsTest {

    @Test
    public void testCharType() {
        SQLTypeConstants constant = SQLTypeConstants.fromValue("CHAR");

        assertEquals(SQLTypeConstants.CHAR, constant);
        assertEquals("CHAR", constant.name());
        assertEquals(0, (int) constant.getMinimumBySQLType());
        assertEquals(64000, (int) constant.getMaximumBySQLType());

        assertFalse(constant.isBlob());
        assertFalse(constant.isDate());
        assertFalse(constant.isLob());
        assertFalse(constant.isTime());
        assertFalse(constant.isTimestamp());
    }

    @Test
    public void testVarcharType() {
        SQLTypeConstants constant = SQLTypeConstants.fromValue("VARCHAR");

        assertEquals(SQLTypeConstants.VARCHAR, constant);
        assertEquals("VARCHAR", constant.name());
        assertEquals(0, (int) constant.getMinimumBySQLType());
        assertEquals(64000, (int) constant.getMaximumBySQLType());

        assertFalse(constant.isBlob());
        assertFalse(constant.isDate());
        assertFalse(constant.isLob());
        assertFalse(constant.isTime());
        assertFalse(constant.isTimestamp());
    }

    @Test
    public void testByteInt() {
        SQLTypeConstants constant = SQLTypeConstants.fromValue("BYTEINT");

        assertEquals(SQLTypeConstants.BYTEINT, constant);
        assertEquals("BYTEINT", constant.name());
        assertEquals(-128, (long) constant.getMinimumBySQLType());
        assertEquals(127, (long) constant.getMaximumBySQLType());

        assertFalse(constant.isBlob());
        assertFalse(constant.isDate());
        assertFalse(constant.isLob());
        assertFalse(constant.isTime());
        assertFalse(constant.isTimestamp());
    }

    @Test
    public void testSmallInt() {
        SQLTypeConstants constant = SQLTypeConstants.fromValue("SMALLINT");

        assertEquals(SQLTypeConstants.SMALLINT, constant);
        assertEquals("SMALLINT", constant.name());
        assertEquals(-32768, (long) constant.getMinimumBySQLType());
        assertEquals(32767, (long) constant.getMaximumBySQLType());

        assertFalse(constant.isBlob());
        assertFalse(constant.isDate());
        assertFalse(constant.isLob());
        assertFalse(constant.isTime());
        assertFalse(constant.isTimestamp());
    }

    @Test
    public void testIntegerType() {
        SQLTypeConstants constant = SQLTypeConstants.fromValue("INTEGER");

        assertEquals(SQLTypeConstants.INTEGER, constant);
        assertEquals("INTEGER", constant.name());
        assertEquals(-2147483648, (long) constant.getMinimumBySQLType());
        assertEquals(2147483647, (long) constant.getMaximumBySQLType());

        assertFalse(constant.isBlob());
        assertFalse(constant.isDate());
        assertFalse(constant.isLob());
        assertFalse(constant.isTime());
        assertFalse(constant.isTimestamp());
    }

    @Test
    public void testBigIntType() {
        SQLTypeConstants constant = SQLTypeConstants.fromValue("BIGINT");

        assertEquals(SQLTypeConstants.BIGINT, constant);
        assertEquals("BIGINT", constant.name());
        assertEquals(-9223372036854775808L, (long) constant.getMinimumBySQLType());
        assertEquals(9223372036854775807L, (long) constant.getMaximumBySQLType());

        assertFalse(constant.isBlob());
        assertFalse(constant.isDate());
        assertFalse(constant.isLob());
        assertFalse(constant.isTime());
        assertFalse(constant.isTimestamp());
    }

    @Test
    public void testFloatType() {
        SQLTypeConstants constant = SQLTypeConstants.fromValue("FLOAT");

        assertEquals(SQLTypeConstants.FLOAT, constant);
        assertEquals("FLOAT", constant.name());
        assertEquals(-1*Double.MAX_VALUE, (Double) constant.getMinimumBySQLType());
        assertEquals(Double.MAX_VALUE, (Double) constant.getMaximumBySQLType());

        assertFalse(constant.isBlob());
        assertFalse(constant.isDate());
        assertFalse(constant.isLob());
        assertFalse(constant.isTime());
        assertFalse(constant.isTimestamp());
    }


    @Test
    public void testDecimalType() {
        SQLTypeConstants constant = SQLTypeConstants.fromValue("DECIMAL");

        assertEquals(SQLTypeConstants.DECIMAL, constant);
        assertEquals("DECIMAL", constant.name());
        assertEquals(BigDecimalConstants.getDecimalMin(), constant.getMinimumBySQLType());
        assertEquals(BigDecimalConstants.getDecimalMax(), constant.getMaximumBySQLType());

        assertFalse(constant.isBlob());
        assertFalse(constant.isDate());
        assertFalse(constant.isLob());
        assertFalse(constant.isTime());
        assertFalse(constant.isTimestamp());
    }

    @Test
    public void testNumberType() {
        SQLTypeConstants constant = SQLTypeConstants.fromValue("NUMBER");

        assertEquals(SQLTypeConstants.NUMBER, constant);
        assertEquals("NUMBER", constant.name());
        assertEquals(BigDecimalConstants.getNumberMin(), constant.getMinimumBySQLType());
        assertEquals(BigDecimalConstants.getNumberMax(), constant.getMaximumBySQLType());

        assertFalse(constant.isBlob());
        assertFalse(constant.isDate());
        assertFalse(constant.isLob());
        assertFalse(constant.isTime());
        assertFalse(constant.isTimestamp());
    }

    @Test
    public void testDateType() {
        SQLTypeConstants constant = SQLTypeConstants.fromValue("DATE");

        assertEquals(SQLTypeConstants.DATE, constant);
        assertEquals("DATE", constant.name());
        assertEquals(LocalDate.parse("0001-01-01"), constant.getMinimumBySQLType());
        assertEquals(LocalDate.parse("9999-12-31"), constant.getMaximumBySQLType());

        assertFalse(constant.isBlob());
        assertTrue(constant.isDate());
        assertFalse(constant.isLob());
        assertFalse(constant.isTime());
        assertFalse(constant.isTimestamp());
    }

    @Test
    public void testTimeType() {
        SQLTypeConstants constant = SQLTypeConstants.fromValue("TIME");

        assertEquals(SQLTypeConstants.TIME, constant);
        assertEquals("TIME", constant.name());
        assertEquals(LocalTime.MIN, constant.getMinimumBySQLType());
        assertEquals(LocalTime.MAX, constant.getMaximumBySQLType());

        assertFalse(constant.isBlob());
        assertFalse(constant.isDate());
        assertFalse(constant.isLob());
        assertTrue(constant.isTime());
        assertFalse(constant.isTimestamp());
    }

    @Test
    public void testTimestampType() {
        SQLTypeConstants constant = SQLTypeConstants.fromValue("TIMESTAMP");

        assertEquals(SQLTypeConstants.TIMESTAMP, constant);
        assertEquals("TIMESTAMP", constant.name());
        assertEquals(Instant.parse("0001-01-01T00:00:00.000000Z"), constant.getMinimumBySQLType());
        assertEquals(Instant.parse("9999-12-31T23:59:59.999999Z"), constant.getMaximumBySQLType());

        assertFalse(constant.isBlob());
        assertFalse(constant.isDate());
        assertFalse(constant.isLob());
        assertFalse(constant.isTime());
        assertTrue(constant.isTimestamp());
    }

    @Test
    public void testTimeWithTimeZoneType() {
        SQLTypeConstants constant = SQLTypeConstants.fromValue("TIME WITH TIME ZONE");

        assertEquals(SQLTypeConstants.TIME_WITH_TIME_ZONE, constant);
        assertEquals("TIME_WITH_TIME_ZONE", constant.name());
        assertEquals(OffsetTime.of(LocalTime.MIN, ZoneOffset.ofHoursMinutes(+12, +59)), constant.getMinimumBySQLType());
        assertEquals(OffsetTime.of(LocalTime.MAX, ZoneOffset.ofHours(-14)), constant.getMaximumBySQLType());

        assertFalse(constant.isBlob());
        assertFalse(constant.isDate());
        assertFalse(constant.isLob());
        assertTrue(constant.isTime());
        assertFalse(constant.isTimestamp());
    }

    @Test
    public void testTimestampWithTimeZoneType() {
        SQLTypeConstants constant = SQLTypeConstants.fromValue("TIMESTAMP WITH TIME ZONE");

        assertEquals(SQLTypeConstants.TIMESTAMP_WITH_TIME_ZONE, constant);
        assertEquals("TIMESTAMP_WITH_TIME_ZONE", constant.name());
        assertEquals(OffsetDateTime.parse("0001-01-01T00:00:00.000000+12:59"), constant.getMinimumBySQLType());
        assertEquals(OffsetDateTime.parse("9999-12-31T23:59:59.999999-14:00"), constant.getMaximumBySQLType());

        assertFalse(constant.isBlob());
        assertFalse(constant.isDate());
        assertFalse(constant.isLob());
        assertFalse(constant.isTime());
        assertTrue(constant.isTimestamp());
    }

    @Test
    public void testBlobType() {
        SQLTypeConstants constant = SQLTypeConstants.fromValue("BLOB");

        assertEquals(SQLTypeConstants.BLOB, constant);
        assertEquals("BLOB", constant.name());
        assertEquals(0, (int) constant.getMinimumBySQLType());
        assertEquals(2097088000, (int) constant.getMaximumBySQLType());

        assertTrue(constant.isBlob());
        assertFalse(constant.isDate());
        assertTrue(constant.isLob());
        assertFalse(constant.isTime());
        assertFalse(constant.isTimestamp());
    }

}
