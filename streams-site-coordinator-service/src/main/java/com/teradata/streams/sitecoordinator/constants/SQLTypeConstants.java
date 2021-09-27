package com.teradata.streams.sitecoordinator.constants;

import java.time.*;
import java.util.Arrays;


public enum SQLTypeConstants {
    // These minimum and maximum limits are found from Teradata Documentation:
    // https://docs.teradata.com/r/Ri8d7iL59tIPr1FZNKPLMw/wtcWaPnqJagQ_EOzuZLgvw

    CHAR("CHAR", (int) 0, (int) 64000),
    VARCHAR("VARCHAR", (int) 0, (int) 64000),
    BYTEINT("BYTEINT", (long) -128, (long) 127),
    SMALLINT("SMALLINT", (long) -32768, (long) 32767),
    INTEGER("INTEGER", (long) -2147483648, (long) 2147483647),
    BIGINT("BIGINT", (long) -9223372036854775808L, (long) 9223372036854775807L),
    FLOAT("FLOAT", -1*Double.MAX_VALUE, Double.MAX_VALUE),
    DECIMAL("DECIMAL", BigDecimalConstants.getDecimalMin(), BigDecimalConstants.getDecimalMax()),
    NUMBER("NUMBER", BigDecimalConstants.getNumberMin(), BigDecimalConstants.getNumberMax()),
    DATE("DATE", LocalDate.parse("0001-01-01"), LocalDate.parse("9999-12-31")),
    TIME("TIME", LocalTime.MIN, LocalTime.MAX),
    TIMESTAMP("TIMESTAMP", Instant.parse("0001-01-01T00:00:00.000000Z"),Instant.parse("9999-12-31T23:59:59.999999Z")),
    // inverse time zones from TD min/max. -offset goes is sprung forward to UTC. +offset is pulled back to UTC.
    TIME_WITH_TIME_ZONE("TIME WITH TIME ZONE", OffsetTime.of(LocalTime.MIN, ZoneOffset.ofHoursMinutes(+12, +59)), OffsetTime.of(LocalTime.MAX, ZoneOffset.ofHours(-14))),
    TIMESTAMP_WITH_TIME_ZONE("TIMESTAMP WITH TIME ZONE", OffsetDateTime.parse("0001-01-01T00:00:00.000000+12:59"), OffsetDateTime.parse("9999-12-31T23:59:59.999999-14:00")),
    BLOB("BLOB", 0, 2097088000);

    private String type;
    private Object minValue;
    private Object maxValue;

    SQLTypeConstants(String type, Object minValue, Object maxValue) {
        this.type = type;
        this.minValue = minValue;
        this.maxValue = maxValue;
    }


    public boolean isTimestamp() {
        return this == TIMESTAMP || this == TIMESTAMP_WITH_TIME_ZONE;
    }

    public boolean isTime() {
        return this == TIME || this == TIME_WITH_TIME_ZONE;
    }

    public boolean isDate() {
        return this == DATE;
    }

    public boolean isBlob() {
        return this == BLOB;
    }

    public Object getMinimumBySQLType() {
        return this.minValue;
    }

    public Object getMaximumBySQLType() {
        return this.maxValue;
    }

    @Override
    public String toString() {
        return this.type;
    }

    public boolean isLob() {
        return this == BLOB;
    }

    public static SQLTypeConstants fromValue(String dataType) {
        return Arrays.stream(SQLTypeConstants.values())
                .filter(e -> e.type.equals(dataType))
                .findFirst()
                .orElseThrow(() -> new IllegalArgumentException("'" + dataType + "' is not a valid SQLDataType"));
    }
}
