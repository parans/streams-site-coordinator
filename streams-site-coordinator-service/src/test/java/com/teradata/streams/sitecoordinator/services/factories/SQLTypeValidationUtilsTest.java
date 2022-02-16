package com.teradata.streams.sitecoordinator.services.factories;

import com.teradata.streams.sitecoordinator.constants.SQLTypeConstants;
import com.teradata.streams.sitecoordinator.dto.stream.RecordFieldTranslationRuleDTO;
import com.teradata.streams.sitecoordinator.models.DBTableColumnMetadata;
import com.teradata.streams.sitecoordinator.services.utils.SQLTypeValidationUtils;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.time.LocalTime;
import java.time.OffsetDateTime;
import java.time.OffsetTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;

import static org.junit.jupiter.api.Assertions.*;

public class SQLTypeValidationUtilsTest {
    @Test
    public void testValidateIntegralWithValuesSuccessfully() {
        RecordFieldTranslationRuleDTO dto = new RecordFieldTranslationRuleDTO();
        dto.setRuleValid(true);
        dto.setDataType("BYTEINT");
        String min = "0";
        String max = "100";

        dto.setMinValue(min);
        dto.setMaxValue(max);

        DBTableColumnMetadata tableColumnInfo = new DBTableColumnMetadata("intCol", "BYTEINT", null, null, null, null, null, null);
        boolean isValid = SQLTypeValidationUtils.validateMinMaxValues(dto, tableColumnInfo);
        assertTrue(isValid);
        assertTrue(dto.isRuleValid());
        assertEquals(min, dto.getMinValue());
        assertEquals(max, dto.getMaxValue());
    }

    @Test
    public void testValidateIntegralWithNullsSuccessfully() {

        RecordFieldTranslationRuleDTO dto = new RecordFieldTranslationRuleDTO();
        dto.setRuleValid(true);
        dto.setDataType("BYTEINT");

        DBTableColumnMetadata tableColumnInfo = new DBTableColumnMetadata("intCol", "BYTEINT", null, null, null, null, null, null);
        boolean isValid = SQLTypeValidationUtils.validateMinMaxValues(dto, tableColumnInfo);
        assertTrue(isValid);
        assertTrue(dto.isRuleValid());
        assertEquals(SQLTypeConstants.BYTEINT.getMinimumBySQLType().toString(), dto.getMinValue());
        assertEquals(SQLTypeConstants.BYTEINT.getMaximumBySQLType().toString(), dto.getMaxValue());
    }

    @Test
    public void testValidateIntegralWithBlanksSuccessfully() {
        RecordFieldTranslationRuleDTO dto = new RecordFieldTranslationRuleDTO();
        dto.setRuleValid(true);
        dto.setDataType("BYTEINT");
        String min = "";
        String max = "";

        dto.setMinValue(min);
        dto.setMaxValue(max);

        DBTableColumnMetadata tableColumnInfo = new DBTableColumnMetadata("intCol", "BYTEINT", null, null, null, null, null, null);
        boolean isValid = SQLTypeValidationUtils.validateMinMaxValues(dto, tableColumnInfo);
        assertTrue(isValid);
        assertTrue(dto.isRuleValid());
        assertEquals(SQLTypeConstants.BYTEINT.getMinimumBySQLType().toString(), dto.getMinValue());
        assertEquals(SQLTypeConstants.BYTEINT.getMaximumBySQLType().toString(), dto.getMaxValue());
    }

    @Test
    public void testValidateIntegralThrowsErrorMinUnderMinimum() {
        RecordFieldTranslationRuleDTO dto = new RecordFieldTranslationRuleDTO();
        dto.setRuleValid(true);
        dto.setDataType("BYTEINT");
        String min = "-200";

        dto.setMinValue(min);

        DBTableColumnMetadata tableColumnInfo = new DBTableColumnMetadata("intCol", "BYTEINT", null, null, null, null, null, null);
        boolean isValid = SQLTypeValidationUtils.validateMinMaxValues(dto, tableColumnInfo);
        assertFalse(isValid);
        assertFalse(dto.isRuleValid());
    }

    @Test
    public void testValidateIntegralThrowsErrorMaxOverMaximum() {
        RecordFieldTranslationRuleDTO dto = new RecordFieldTranslationRuleDTO();
        dto.setRuleValid(true);
        dto.setDataType("BYTEINT");
        String max = "200";

        dto.setMaxValue(max);

        DBTableColumnMetadata tableColumnInfo = new DBTableColumnMetadata("intCol", "BYTEINT", null, null, null, null, null, null);
        boolean isValid = SQLTypeValidationUtils.validateMinMaxValues(dto, tableColumnInfo);
        assertFalse(isValid);
        assertFalse(dto.isRuleValid());
    }

    @Test
    public void testValidateIntegralThrowsErrorMinOverMax() {
        RecordFieldTranslationRuleDTO dto = new RecordFieldTranslationRuleDTO();
        dto.setRuleValid(true);
        dto.setDataType("BYTEINT");
        String min = "100";
        String max = "0";

        dto.setMinValue(min);
        dto.setMaxValue(max);

        DBTableColumnMetadata tableColumnInfo = new DBTableColumnMetadata("intCol", "BYTEINT", null, null, null, null, null, null);
        boolean isValid = SQLTypeValidationUtils.validateMinMaxValues(dto, tableColumnInfo);
        assertFalse(isValid);
        assertFalse(dto.isRuleValid());
    }


    // --------- FloatingPoint Validation Tests -----------

    @Test
    public void testValidateFloatingPointWithValuesSuccessfully() {
        RecordFieldTranslationRuleDTO dto = new RecordFieldTranslationRuleDTO();
        dto.setRuleValid(true);
        dto.setDataType("FLOAT");
        String min = "0.0";
        String max = "100.5";

        dto.setMinValue(min);
        dto.setMaxValue(max);

        DBTableColumnMetadata tableColumnInfo = new DBTableColumnMetadata("floatCol", "FLOAT", null, null, null, null, null, null);
        boolean isValid = SQLTypeValidationUtils.validateMinMaxValues(dto, tableColumnInfo);
        assertTrue(isValid);
        assertTrue(dto.isRuleValid());
        assertEquals(min, dto.getMinValue());
        assertEquals(max, dto.getMaxValue());
    }

    @Test
    public void testValidateFloatingPointWithNullsSuccessfully() {

        RecordFieldTranslationRuleDTO dto = new RecordFieldTranslationRuleDTO();
        dto.setRuleValid(true);
        dto.setDataType("FLOAT");

        DBTableColumnMetadata tableColumnInfo = new DBTableColumnMetadata("floatCol", "FLOAT", null, null, null, null, null, null);
        boolean isValid = SQLTypeValidationUtils.validateMinMaxValues(dto, tableColumnInfo);
        assertTrue(isValid);
        assertTrue(dto.isRuleValid());
        assertEquals(SQLTypeConstants.FLOAT.getMinimumBySQLType().toString(), dto.getMinValue());
        assertEquals(SQLTypeConstants.FLOAT.getMaximumBySQLType().toString(), dto.getMaxValue());
    }

    @Test
    public void testValidateFloatingPointWithBlanksSuccessfully() {
        RecordFieldTranslationRuleDTO dto = new RecordFieldTranslationRuleDTO();
        dto.setRuleValid(true);
        dto.setDataType("FLOAT");
        String min = "";
        String max = "";

        dto.setMinValue(min);
        dto.setMaxValue(max);

        DBTableColumnMetadata tableColumnInfo = new DBTableColumnMetadata("floatCol", "FLOAT", null, null, null, null, null, null);
        boolean isValid = SQLTypeValidationUtils.validateMinMaxValues(dto, tableColumnInfo);
        assertTrue(isValid);
        assertTrue(dto.isRuleValid());
        assertEquals(SQLTypeConstants.FLOAT.getMinimumBySQLType().toString(), dto.getMinValue());
        assertEquals(SQLTypeConstants.FLOAT.getMaximumBySQLType().toString(), dto.getMaxValue());
    }

    @Test
    public void testValidateFloatingPointThrowsErrorMinUnderMinimum() {
        RecordFieldTranslationRuleDTO dto = new RecordFieldTranslationRuleDTO();
        dto.setRuleValid(true);
        dto.setDataType("FLOAT");
        String min = "-2E308";

        dto.setMinValue(min);

        DBTableColumnMetadata tableColumnInfo = new DBTableColumnMetadata("floatCol", "FLOAT", null, null, null, null, null, null);
        boolean isValid = SQLTypeValidationUtils.validateMinMaxValues(dto, tableColumnInfo);
        assertFalse(isValid);
        assertFalse(dto.isRuleValid());
    }

    @Test
    public void testValidateFloatingPointThrowsErrorMaxOverMaximum() {
        RecordFieldTranslationRuleDTO dto = new RecordFieldTranslationRuleDTO();
        dto.setRuleValid(true);
        dto.setDataType("FLOAT");
        String max = "2E308";

        dto.setMaxValue(max);

        DBTableColumnMetadata tableColumnInfo = new DBTableColumnMetadata("floatCol", "FLOAT", null, null, null, null, null, null);
        boolean isValid = SQLTypeValidationUtils.validateMinMaxValues(dto, tableColumnInfo);
        assertFalse(isValid);
        assertFalse(dto.isRuleValid());
    }

    @Test
    public void testValidateFloatingPointThrowsErrorMinOverMax() {
        RecordFieldTranslationRuleDTO dto = new RecordFieldTranslationRuleDTO();
        dto.setRuleValid(true);
        dto.setDataType("FLOAT");
        String min = "100.5";
        String max = "0.0";

        dto.setMinValue(min);
        dto.setMaxValue(max);

        DBTableColumnMetadata tableColumnInfo = new DBTableColumnMetadata("floatCol", "FLOAT", null, null, null, null, null, null);
        boolean isValid = SQLTypeValidationUtils.validateMinMaxValues(dto, tableColumnInfo);
        assertFalse(isValid);
        assertFalse(dto.isRuleValid());
    }

    // --------- BigDecimal Validation Tests -----------

    // todo: create two tests testing number(*) and number(*, 3)

    @Test
    public void testValidateBigDecimalThrowsErrorMinUnderMinimum() {
        RecordFieldTranslationRuleDTO dto = getBigDecimalRecordTranslationDTO();
        dto.setRuleValid(true);
        dto.setMinValue("-2E308");
        DBTableColumnMetadata tableColumnInfo = new DBTableColumnMetadata("decimalCol", "NUMBER", null, null, 38, 0, null, null);
        boolean isValid = SQLTypeValidationUtils.validateMinMaxValues(dto, tableColumnInfo);
        assertFalse(isValid);

        assertFalse(dto.isRuleValid());
    }


    @Test
    public void testValidateBigDecimalThrowsErrorMaxOverMaximum() {
        RecordFieldTranslationRuleDTO dto = getBigDecimalRecordTranslationDTO();
        dto.setRuleValid(true);
        dto.setMaxValue("2E308");
        DBTableColumnMetadata tableColumnInfo = new DBTableColumnMetadata("decimalCol", "NUMBER", null, null, 38, 0, null, null);
        boolean isValid = SQLTypeValidationUtils.validateMinMaxValues(dto, tableColumnInfo);
        assertFalse(isValid);

        assertFalse(dto.isRuleValid());
    }

    @Test
    public void testValidateBigDecimalThrowsErrorMinOverMax() {
        RecordFieldTranslationRuleDTO dto = getBigDecimalRecordTranslationDTO();
        dto.setRuleValid(true);
        dto.setMinValue("2");
        dto.setMaxValue("1");
        DBTableColumnMetadata tableColumnInfo = new DBTableColumnMetadata("decimalCol", "NUMBER", null, null, 38, 0, null, null);
        boolean isValid = SQLTypeValidationUtils.validateMinMaxValues(dto, tableColumnInfo);
        assertFalse(isValid);

        assertFalse(dto.isRuleValid());
    }

    private RecordFieldTranslationRuleDTO getBigDecimalRecordTranslationDTO() {
        RecordFieldTranslationRuleDTO dto = new RecordFieldTranslationRuleDTO();

        dto.setTargetColumn("decimalCol");
        dto.setDataType("NUMBER");
        dto.setPropertyPath("/decimalPath");

        return dto;
    }


//     --------- Date Validation Tests -----------

    @Test
    public void testValidateDateWithValuesSuccessfully() {
        RecordFieldTranslationRuleDTO dto = new RecordFieldTranslationRuleDTO();
        dto.setRuleValid(true);
        dto.setDataType("DATE");
        String min = "1900-01-01";
        String max = "1901-12-31";

        dto.setMinValue(min);
        dto.setMaxValue(max);

        DBTableColumnMetadata tableColumnInfo = new DBTableColumnMetadata("dateCol", "DATE", null, null, null, null, null, null);
        boolean isValid = SQLTypeValidationUtils.validateMinMaxValues(dto, tableColumnInfo);
        assertTrue(isValid);
        assertTrue(dto.isRuleValid());
        assertEquals(min, dto.getMinValue());
        assertEquals(max, dto.getMaxValue());
    }

    @Test
    public void testValidateDateWithNullsSuccessfully() {
        RecordFieldTranslationRuleDTO dto = new RecordFieldTranslationRuleDTO();
        dto.setRuleValid(true);
        dto.setDataType("DATE");

        DBTableColumnMetadata tableColumnInfo = new DBTableColumnMetadata("dateCol", "DATE", null, null, null, null, null,null);
        boolean isValid = SQLTypeValidationUtils.validateMinMaxValues(dto, tableColumnInfo);
        assertTrue(isValid);

        assertTrue(dto.isRuleValid());
        assertEquals(SQLTypeConstants.DATE.getMinimumBySQLType().toString(), dto.getMinValue());
        assertEquals(SQLTypeConstants.DATE.getMaximumBySQLType().toString(), dto.getMaxValue());
    }

    @Test
    public void testValidateDateWithBlanksSuccessfully() {
        RecordFieldTranslationRuleDTO dto = new RecordFieldTranslationRuleDTO();
        dto.setRuleValid(true);
        dto.setDataType("DATE");

        String min = "";
        String max = "";

        dto.setMinValue(min);
        dto.setMaxValue(max);

        DBTableColumnMetadata tableColumnInfo = new DBTableColumnMetadata("dateCol", "DATE", null, null, null, null, null, null);
        boolean isValid = SQLTypeValidationUtils.validateMinMaxValues(dto, tableColumnInfo);
        assertTrue(isValid);

        assertTrue(dto.isRuleValid());
        assertEquals(SQLTypeConstants.DATE.getMinimumBySQLType().toString(), dto.getMinValue());
        assertEquals(SQLTypeConstants.DATE.getMaximumBySQLType().toString(), dto.getMaxValue());
    }

    @Test
    public void testValidateDateThrowsErrorMinUnderMinimum() {
        RecordFieldTranslationRuleDTO dto = new RecordFieldTranslationRuleDTO();
        dto.setRuleValid(true);
        dto.setDataType("DATE");

        String min = "-9999-01-01";
        String max = "";

        dto.setMinValue(min);
        dto.setMaxValue(max);

        DBTableColumnMetadata tableColumnInfo = new DBTableColumnMetadata("dateCol", "DATE", null, null, null, null, null, null);
        boolean isValid = SQLTypeValidationUtils.validateMinMaxValues(dto, tableColumnInfo);
        assertFalse(isValid);

        assertFalse(dto.isRuleValid());
    }

    @Test
    public void testValidateDateThrowsErrorMinOverMax() {
        RecordFieldTranslationRuleDTO dto = new RecordFieldTranslationRuleDTO();
        dto.setRuleValid(true);
        dto.setDataType("DATE");
        String min = "1901-12-31";
        String max = "1900-01-01";

        dto.setMinValue(min);
        dto.setMaxValue(max);

        DBTableColumnMetadata tableColumnInfo = new DBTableColumnMetadata("dateCol", "DATE", null, null, null, null, null,null);
        boolean isValid = SQLTypeValidationUtils.validateMinMaxValues(dto, tableColumnInfo);
        assertFalse(isValid);
        assertFalse(dto.isRuleValid());
    }


    // --------- Time Validation Tests -----------

    @Test
    public void testValidateTimeWithValuesSuccessfully() {
        RecordFieldTranslationRuleDTO dto = new RecordFieldTranslationRuleDTO();
        dto.setRuleValid(true);
        dto.setDataType("TIME");
        String min = "03:23:44";
        String max = "12:30:56";

        dto.setMinValue(min);
        dto.setMaxValue(max);

        DBTableColumnMetadata tableColumnInfo = new DBTableColumnMetadata("timeCol", "TIME", null, null, null, null, null, null);
        boolean isValid = SQLTypeValidationUtils.validateMinMaxValues(dto, tableColumnInfo);
        assertTrue(isValid);
        assertTrue(dto.isRuleValid());
        assertEquals(min, dto.getMinValue());
        assertEquals(max, dto.getMaxValue());
    }

    @Test
    public void testValidateTimeWithNullsSuccessfully() {
        RecordFieldTranslationRuleDTO dto = new RecordFieldTranslationRuleDTO();
        dto.setRuleValid(true);
        dto.setDataType("TIME");

        DBTableColumnMetadata tableColumnInfo = new DBTableColumnMetadata("timeCol", "TIME", null, null, null, null, null, null);
        boolean isValid = SQLTypeValidationUtils.validateMinMaxValues(dto, tableColumnInfo);
        assertTrue(isValid);

        DateTimeFormatter fmt = DateTimeFormatter.ofPattern(SQLTypeValidationUtils.TIME_DEFAULT_FORMAT);
        assertTrue(dto.isRuleValid());
        assertEquals(fmt.format((LocalTime) SQLTypeConstants.TIME.getMinimumBySQLType()), dto.getMinValue());
        assertEquals(fmt.format((LocalTime) SQLTypeConstants.TIME.getMaximumBySQLType()), dto.getMaxValue());
    }

    @Test
    public void testValidateTimeWithBlanksSuccessfully() {
        RecordFieldTranslationRuleDTO dto = new RecordFieldTranslationRuleDTO();
        dto.setRuleValid(true);
        dto.setDataType("TIME");

        String min = "";
        String max = "";

        dto.setMinValue(min);
        dto.setMaxValue(max);

        DBTableColumnMetadata tableColumnInfo = new DBTableColumnMetadata("timeCol", "TIME", null, null, null, null, null, null);
        boolean isValid = SQLTypeValidationUtils.validateMinMaxValues(dto, tableColumnInfo);
        assertTrue(isValid);

        DateTimeFormatter fmt = DateTimeFormatter.ofPattern(SQLTypeValidationUtils.TIME_DEFAULT_FORMAT);
        assertTrue(dto.isRuleValid());
        assertEquals(fmt.format((LocalTime) SQLTypeConstants.TIME.getMinimumBySQLType()), dto.getMinValue());
        assertEquals(fmt.format((LocalTime) SQLTypeConstants.TIME.getMaximumBySQLType()), dto.getMaxValue());
    }




    @Test
    public void testValidateTimeThrowsErrorMinOverMax() {
        RecordFieldTranslationRuleDTO dto = new RecordFieldTranslationRuleDTO();
        dto.setRuleValid(true);
        dto.setDataType("TIME");

        String min = "12:30:56";
        String max = "03:23:44";

        dto.setMinValue(min);
        dto.setMaxValue(max);

        DBTableColumnMetadata tableColumnInfo = new DBTableColumnMetadata("timeCol", "TIME", null, null, null, null, null, null);
        boolean isValid = SQLTypeValidationUtils.validateMinMaxValues(dto, tableColumnInfo);
        assertFalse(isValid);
        assertFalse(dto.isRuleValid());
    }

    // ---------- TIME WITH TIME ZONE -------------
    @Test
    public void testValidateTimeWithTimeZoneWithValuesSuccessfully() {
        RecordFieldTranslationRuleDTO dto = new RecordFieldTranslationRuleDTO();
        dto.setRuleValid(true);
        dto.setDataType("TIME_WITH_TIME_ZONE");
        String min = "03:23:44+01:00";
        String max = "12:30:56-01:00";

        dto.setMinValue(min);
        dto.setMaxValue(max);

        DBTableColumnMetadata tableColumnInfo = new DBTableColumnMetadata("timeCol", "TIME_WITH_TIME_ZONE", null, null, null, null, null, null);
        boolean isValid = SQLTypeValidationUtils.validateMinMaxValues(dto, tableColumnInfo);
        assertTrue(isValid);
        assertTrue(dto.isRuleValid());
        assertEquals(min, dto.getMinValue());
        assertEquals(max, dto.getMaxValue());
    }

    @Test
    public void testValidateTimeWithTimeZoneWithNullsSuccessfully() {
        RecordFieldTranslationRuleDTO dto = new RecordFieldTranslationRuleDTO();
        dto.setRuleValid(true);
        dto.setDataType("TIME_WITH_TIME_ZONE");

        DBTableColumnMetadata tableColumnInfo = new DBTableColumnMetadata("timeCol", "TIME_WITH_TIME_ZONE", null, null, null, null, null, null);
        boolean isValid = SQLTypeValidationUtils.validateMinMaxValues(dto, tableColumnInfo);
        assertTrue(isValid);

        DateTimeFormatter fmt = DateTimeFormatter.ofPattern(SQLTypeValidationUtils.TIME_WITH_TIME_ZONE_DEFAULT_FORMAT);
        assertTrue(dto.isRuleValid());
        assertEquals(fmt.format((OffsetTime) SQLTypeConstants.TIME_WITH_TIME_ZONE.getMinimumBySQLType()), dto.getMinValue());
        assertEquals(fmt.format((OffsetTime) SQLTypeConstants.TIME_WITH_TIME_ZONE.getMaximumBySQLType()), dto.getMaxValue());
    }

    @Test
    public void testValidateTimeWithTimeZoneWithBlanksSuccessfully() {
        RecordFieldTranslationRuleDTO dto = new RecordFieldTranslationRuleDTO();
        dto.setRuleValid(true);
        dto.setDataType("TIME_WITH_TIME_ZONE");

        String min = "";
        String max = "";

        dto.setMinValue(min);
        dto.setMaxValue(max);

        DBTableColumnMetadata tableColumnInfo = new DBTableColumnMetadata("timeCol", "TIME_WITH_TIME_ZONE", null, null, null, null, null, null);
        boolean isValid = SQLTypeValidationUtils.validateMinMaxValues(dto, tableColumnInfo);
        assertTrue(isValid);

        DateTimeFormatter fmt = DateTimeFormatter.ofPattern(SQLTypeValidationUtils.TIME_WITH_TIME_ZONE_DEFAULT_FORMAT);
        assertTrue(dto.isRuleValid());
        assertEquals(fmt.format((OffsetTime) SQLTypeConstants.TIME_WITH_TIME_ZONE.getMinimumBySQLType()), dto.getMinValue());
        assertEquals(fmt.format((OffsetTime) SQLTypeConstants.TIME_WITH_TIME_ZONE.getMaximumBySQLType()), dto.getMaxValue());
    }




    @Test
    public void testValidateTimeWithTimeZoneThrowsErrorMinOverMax() {
        RecordFieldTranslationRuleDTO dto = new RecordFieldTranslationRuleDTO();
        dto.setRuleValid(true);
        dto.setDataType("TIME_WITH_TIME_ZONE");

        String min = "12:30:56-01:00";
        String max = "03:23:44+01:00";

        dto.setMinValue(min);
        dto.setMaxValue(max);

        DBTableColumnMetadata tableColumnInfo = new DBTableColumnMetadata("timeCol", "TIME_WITH_TIME_ZONE", null, null, null, null, null, null);
        boolean isValid = SQLTypeValidationUtils.validateMinMaxValues(dto, tableColumnInfo);
        assertFalse(isValid);
        assertFalse(dto.isRuleValid());
    }

    @Test
    void testValidateTimeWithTimeZoneHandlesMinLessThanTDMin() {
        RecordFieldTranslationRuleDTO dto = new RecordFieldTranslationRuleDTO();
        dto.setRuleValid(true);
        dto.setDataType("TIME_WITH_TIME_ZONE");

        String min = "00:00:00+13:00";
        String max = "03:23:44+01:00";

        dto.setMinValue(min);
        dto.setMaxValue(max);

        DBTableColumnMetadata tableColumnInfo = new DBTableColumnMetadata("timeCol", "TIME_WITH_TIME_ZONE", null, null, null, null, null, null);
        boolean isValid = SQLTypeValidationUtils.validateMinMaxValues(dto, tableColumnInfo);
        assertFalse(isValid);
        assertFalse(dto.isRuleValid());
    }
    
    @Test
    void testValidateTimeWithTimeZoneHandlesMaxMoreThanTDMax() {
        RecordFieldTranslationRuleDTO dto = new RecordFieldTranslationRuleDTO();
        dto.setRuleValid(true);
        dto.setDataType("TIME_WITH_TIME_ZONE");

        String min = "00:02:30+05:00";
        String max = "23:59:59-14:30";

        dto.setMinValue(min);
        dto.setMaxValue(max);

        DBTableColumnMetadata tableColumnInfo = new DBTableColumnMetadata("timeCol", "TIME_WITH_TIME_ZONE", null, null, null, null, null, null);
        boolean isValid = SQLTypeValidationUtils.validateMinMaxValues(dto, tableColumnInfo);
        assertFalse(isValid);
        assertFalse(dto.isRuleValid());
    }

    // ---------- TIMESTAMP -------------


    @Test
    public void testValidateTimestampWithValuesSuccessfully() {
        RecordFieldTranslationRuleDTO dto = new RecordFieldTranslationRuleDTO();
        dto.setRuleValid(true);
        dto.setDataType("TIMESTAMP");
        String min = "0001-01-01 00:00:00";
        String max = "9999-12-31 23:59:59";

        dto.setMinValue(min);
        dto.setMaxValue(max);

        DBTableColumnMetadata tableColumnInfo = new DBTableColumnMetadata("timestampCol", "TIMESTAMP", null, null, null, null, null, null);
        boolean isValid = SQLTypeValidationUtils.validateMinMaxValues(dto, tableColumnInfo);
        assertTrue(isValid);
        assertTrue(dto.isRuleValid());
        assertEquals(min, dto.getMinValue());
        assertEquals(max, dto.getMaxValue());
    }

    @Test
    public void testValidateTimestampWithNullsSuccessfully() {
        RecordFieldTranslationRuleDTO dto = new RecordFieldTranslationRuleDTO();
        dto.setRuleValid(true);
        dto.setDataType("TIMESTAMP");

        DBTableColumnMetadata tableColumnInfo = new DBTableColumnMetadata("timestampCol", "TIMESTAMP", null, null, null, null, null, null);
        boolean isValid = SQLTypeValidationUtils.validateMinMaxValues(dto, tableColumnInfo);
        assertTrue(isValid);


        OffsetDateTime expectedMin = ((Instant) SQLTypeConstants.TIMESTAMP.getMinimumBySQLType()).atOffset(ZoneOffset.UTC);
        OffsetDateTime expectedMax = ((Instant) SQLTypeConstants.TIMESTAMP.getMaximumBySQLType()).atOffset(ZoneOffset.UTC);
        DateTimeFormatter fmt = DateTimeFormatter.ofPattern(SQLTypeValidationUtils.TIMESTAMP_DEFAULT_FORMAT);
        assertTrue(dto.isRuleValid());
        assertEquals(fmt.format(expectedMin), dto.getMinValue());
        assertEquals(fmt.format(expectedMax), dto.getMaxValue());
    }

    @Test
    public void testValidateTimestampWithBlanksSuccessfully() {
        RecordFieldTranslationRuleDTO dto = new RecordFieldTranslationRuleDTO();
        dto.setRuleValid(true);
        dto.setDataType("TIMESTAMP");

        String min = "";
        String max = "";

        dto.setMinValue(min);
        dto.setMaxValue(max);

        DBTableColumnMetadata tableColumnInfo = new DBTableColumnMetadata("timestampCol", "TIMESTAMP", null, null, null, null, null, null);
        boolean isValid = SQLTypeValidationUtils.validateMinMaxValues(dto, tableColumnInfo);
        assertTrue(isValid);

        OffsetDateTime expectedMin = ((Instant) SQLTypeConstants.TIMESTAMP.getMinimumBySQLType()).atOffset(ZoneOffset.UTC);
        OffsetDateTime expectedMax = ((Instant) SQLTypeConstants.TIMESTAMP.getMaximumBySQLType()).atOffset(ZoneOffset.UTC);
        DateTimeFormatter fmt = DateTimeFormatter.ofPattern(SQLTypeValidationUtils.TIMESTAMP_DEFAULT_FORMAT);
        assertTrue(dto.isRuleValid());
        assertEquals(fmt.format(expectedMin), dto.getMinValue());
        assertEquals(fmt.format(expectedMax), dto.getMaxValue());
    }

    @Test
    public void testValidateTimestampThrowsErrorMinOverMax() {
        RecordFieldTranslationRuleDTO dto = new RecordFieldTranslationRuleDTO();
        dto.setRuleValid(true);
        dto.setDataType("TIMESTAMP");

        String min = "9999-12-31 23:59:59";
        String max = "0001-01-01 00:00:00";

        dto.setMinValue(min);
        dto.setMaxValue(max);

        DBTableColumnMetadata tableColumnInfo = new DBTableColumnMetadata("timestampCol", "TIMESTAMP", null, null, null, null, null, null);
        boolean isValid = SQLTypeValidationUtils.validateMinMaxValues(dto, tableColumnInfo);
        assertFalse(isValid);
        assertFalse(dto.isRuleValid());
    }
    
    @Test
    void testValidateTimestampWithMinLowerThanTDMin() {
        RecordFieldTranslationRuleDTO dto = new RecordFieldTranslationRuleDTO();
        dto.setRuleValid(true);
        dto.setDataType("TIMESTAMP");

        String min = "0000-01-01 00:00:00";
        String max = "2000-01-01 00:00:00";

        dto.setMinValue(min);
        dto.setMaxValue(max);

        DBTableColumnMetadata tableColumnInfo = new DBTableColumnMetadata("timestampCol", "TIMESTAMP", null, null, null, null, null, null);
        boolean isValid = SQLTypeValidationUtils.validateMinMaxValues(dto, tableColumnInfo);
        assertFalse(isValid);
        assertFalse(dto.isRuleValid());
    }

    // ---------- TIMESTAMP WITH TIME ZONE -------------


    @Test
    public void testValidateTimestampWithTimeZoneWithValuesSuccessfully() {
        RecordFieldTranslationRuleDTO dto = new RecordFieldTranslationRuleDTO();
        dto.setRuleValid(true);
        dto.setDataType("TIMESTAMP_WITH_TIME_ZONE");
        String min = "0001-01-01 00:00:00+11:59";
        String max = "9999-12-31 23:59:59-14:00";

        dto.setMinValue(min);
        dto.setMaxValue(max);

        DBTableColumnMetadata tableColumnInfo = new DBTableColumnMetadata("timestampCol", "TIMESTAMP_WITH_TIME_ZONE", null, null, null, null, null, null);
        boolean isValid = SQLTypeValidationUtils.validateMinMaxValues(dto, tableColumnInfo);
        assertTrue(isValid);
        assertTrue(dto.isRuleValid());
        String minActual = dto.getMinValue().replace('T', ' ');
        String maxActual = dto.getMaxValue().replace('T', ' ');
        assertEquals(min, minActual);
        assertEquals(max, maxActual);
    }

    @Test
    public void testValidateTimestampWithTimeZoneWithNullsSuccessfully() {
        RecordFieldTranslationRuleDTO dto = new RecordFieldTranslationRuleDTO();
        dto.setRuleValid(true);
        dto.setDataType("TIMESTAMP_WITH_TIME_ZONE");

        DBTableColumnMetadata tableColumnInfo = new DBTableColumnMetadata("timestampCol", "TIMESTAMP_WITH_TIME_ZONE", null, null, null, null, null, null);
        boolean isValid = SQLTypeValidationUtils.validateMinMaxValues(dto, tableColumnInfo);
        assertTrue(isValid);

        DateTimeFormatter fmt = DateTimeFormatter.ofPattern(SQLTypeValidationUtils.TIMESTAMP_WITH_TIME_ZONE_DEFAULT_FORMAT);
        assertTrue(dto.isRuleValid());
        assertEquals(fmt.format((OffsetDateTime) SQLTypeConstants.TIMESTAMP_WITH_TIME_ZONE.getMinimumBySQLType()), dto.getMinValue());
        assertEquals(fmt.format((OffsetDateTime) SQLTypeConstants.TIMESTAMP_WITH_TIME_ZONE.getMaximumBySQLType()), dto.getMaxValue());
    }

    @Test
    public void testValidateTimestampWithTimeZoneWithBlanksSuccessfully() {
        RecordFieldTranslationRuleDTO dto = new RecordFieldTranslationRuleDTO();
        dto.setRuleValid(true);
        dto.setDataType("TIMESTAMP_WITH_TIME_ZONE");

        String min = "";
        String max = "";

        dto.setMinValue(min);
        dto.setMaxValue(max);

        DBTableColumnMetadata tableColumnInfo = new DBTableColumnMetadata("timestampCol", "TIMESTAMP_WITH_TIME_ZONE", null, null, null, null, null, null);
        boolean isValid = SQLTypeValidationUtils.validateMinMaxValues(dto, tableColumnInfo);
        assertTrue(isValid);

        DateTimeFormatter fmt = DateTimeFormatter.ofPattern(SQLTypeValidationUtils.TIMESTAMP_WITH_TIME_ZONE_DEFAULT_FORMAT);
        assertTrue(dto.isRuleValid());
        assertEquals(fmt.format((OffsetDateTime) SQLTypeConstants.TIMESTAMP_WITH_TIME_ZONE.getMinimumBySQLType()), dto.getMinValue());
        assertEquals(fmt.format((OffsetDateTime) SQLTypeConstants.TIMESTAMP_WITH_TIME_ZONE.getMaximumBySQLType()), dto.getMaxValue());
    }

    @Test
    public void testValidateTimestampWithTimeZoneThrowsErrorMinOverMax() {
        RecordFieldTranslationRuleDTO dto = new RecordFieldTranslationRuleDTO();
        dto.setRuleValid(true);
        dto.setDataType("TIMESTAMP_WITH_TIME_ZONE");

        String min = "9999-12-31 23:59:59-14:00";
        String max = "0001-01-01 00:00:00+11:59";

        dto.setMinValue(min);
        dto.setMaxValue(max);

        DBTableColumnMetadata tableColumnInfo = new DBTableColumnMetadata("timestampCol", "TIMESTAMP_WITH_TIME_ZONE", null, null, null, null, null, null);
        boolean isValid = SQLTypeValidationUtils.validateMinMaxValues(dto, tableColumnInfo);
        assertFalse(isValid);
        assertFalse(dto.isRuleValid());
    }
    
    @Test
    void testValidateTimestampWithTimeZoneWithMinLowerThanTDMin() {
        RecordFieldTranslationRuleDTO dto = new RecordFieldTranslationRuleDTO();
        dto.setRuleValid(true);
        dto.setDataType("TIMESTAMP_WITH_TIME_ZONE");
        
        String min = "0000-01-01 00:00:00+12:59";
        String max = "2000-01-02 03:04:05+06:00";
        
        dto.setMinValue(min);
        dto.setMaxValue(max);
        DBTableColumnMetadata tableColumnInfo = new DBTableColumnMetadata("timestampCol", "TIMESTAMP_WITH_TIME_ZONE", null, null, null, null, null, null);
        boolean isValid = SQLTypeValidationUtils.validateMinMaxValues(dto, tableColumnInfo);
        assertFalse(isValid);
        assertFalse(dto.isRuleValid());
    }
    
    @Test
    void testValidateTimestampWithTimeZoneWithMaxHigherThanTDMax() {
        RecordFieldTranslationRuleDTO dto = new RecordFieldTranslationRuleDTO();
        dto.setRuleValid(true);
        dto.setDataType("TIMESTAMP_WITH_TIME_ZONE");

        String min = "2000-01-01 00:00:00+12:59";
        String max = "9999-12-31 23:59:59-14:30";

        dto.setMinValue(min);
        dto.setMaxValue(max);
        DBTableColumnMetadata tableColumnInfo = new DBTableColumnMetadata("timestampCol", "TIMESTAMP_WITH_TIME_ZONE", null, null, null, null, null, null);
        boolean isValid = SQLTypeValidationUtils.validateMinMaxValues(dto, tableColumnInfo);
        assertFalse(isValid);
        assertFalse(dto.isRuleValid());
    }
}
