package com.teradata.streams.sitecoordinator.services.utils;

import com.teradata.streams.sitecoordinator.constants.BigDecimalConstants;
import com.teradata.streams.sitecoordinator.constants.SQLTypeConstants;
import com.teradata.streams.sitecoordinator.dto.stream.RecordFieldTranslationRuleDTO;
import com.teradata.streams.sitecoordinator.models.DBTableColumnMetadata;
import org.apache.commons.lang3.StringUtils;

import java.math.BigDecimal;
import java.math.MathContext;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.OffsetDateTime;
import java.time.OffsetTime;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

/**
 * Methods used for validating user's field definition against column metadata queried from the database.
 */
public final class SQLTypeValidationUtils {

    private SQLTypeValidationUtils(){}

    private static final Set<String> NUMERIC_SQL_TYPES_WITH_PRECISION_SCALE = new HashSet<>(
            List.of("DECIMAL","DEC","NUMERIC","NUMBER"));

    private static final Set<String> NUMERIC_SQL_TYPES_FLOAT = new HashSet<>(
            List.of("FLOAT"));

    private static final Set<String> NUMERIC_SQL_TYPES_INTEGRAL = new HashSet<>(
            List.of("BYTEINT", "SMALLINT", "INTEGER", "BIGINT"));

    private static final Set<String> TEMPORAL_SQL_TYPES = new HashSet<>(
            List.of("DATE", "TIME", "TIME_WITH_TIME_ZONE", "TIMESTAMP", "TIMESTAMP_WITH_TIME_ZONE"));

    public static final String NUMERIC_VALUE_OUTSIDE_TERADATA_MINIMUM = "Provided Mininum Boundary, %s, is less than Teradata's Minimum Boundary, %s.";
    public static final String NUMERIC_VALUE_OUTSIDE_TERADATA_MAXIMUM = "Provided Maximum Boundary, %s, is greater than Teradata's Maximum Boundary, %s.";
    public static final String NUMERIC_MINIMUM_VALUE_GREATER_THAN_MAXIMUM_VALUE = "Provided Minimum Boundary, %s, is greater than or equal to the provided Maximum Boundary, %s.";

    public static final String DATETIME_VALUE_OUTSIDE_TERADATA_MINIMUM = "Provided Mininum Boundary, %s, is before the Teradata's Minimum Boundary, %s.";
    public static final String DATETIME_VALUE_OUTSIDE_TERADATA_MAXIMUM = "Provided Maximum Boundary, %s, is after the Teradata's Maximum Boundary, %s.";
    public static final String DATETIME_MINIMUM_VALUE_GREATER_THAN_MAXIMUM_VALUE = "Provided Minimum Boundary, %s, is equivalent to or after the provided Maximum Boundary, %s.";

    public static final String DATE_DEFAULT_FORMAT = "uuuu-MM-dd";
    public static final String TIME_DEFAULT_FORMAT = "HH:mm:[ss]";
    public static final String TIME_WITH_TIME_ZONE_DEFAULT_FORMAT = "HH:mm:[ss][XXX][X]";
    public static final String TIMESTAMP_DEFAULT_FORMAT = "uuuu-MM-dd HH:mm:ss[.SSSSSS]";
    public static final String TIMESTAMP_WITH_TIME_ZONE_DEFAULT_FORMAT = "uuuu-MM-dd HH:mm:ss[.SSSSSS][XXX][X]";

    /**
     * Ensures user overrides of min/max values are valid against Teradata Database limits and sets default values
     * for recordFieldTranslationRuleDto(s) that do not have user overrides.
     * Database column metadata is also used to confirm bounds of specific types, e.g. NUMBER, DECIMAL
     * Only applies to type that use min/max concept. (INTEGRAL, FLOATING, DECIMAL, TEMPORAL), ignored for other types
     * @param recordFieldTranslationRuleDTO user provided translation rule
     * @param tableColumnInfo column metadata from database
     * @return true for successful validation
     */
    public static boolean validateMinMaxValues(RecordFieldTranslationRuleDTO recordFieldTranslationRuleDTO, DBTableColumnMetadata tableColumnInfo) {
        if (NUMERIC_SQL_TYPES_INTEGRAL.contains(recordFieldTranslationRuleDTO.getDataType())) {
            return validateIntegralMinMaxValues(recordFieldTranslationRuleDTO);
        } else if (NUMERIC_SQL_TYPES_FLOAT.contains(recordFieldTranslationRuleDTO.getDataType())) {
            return validateFloatMinMaxValues(recordFieldTranslationRuleDTO);
        } else if (NUMERIC_SQL_TYPES_WITH_PRECISION_SCALE.contains(recordFieldTranslationRuleDTO.getDataType())) {
            return validateBigDecimalMinMaxValues(recordFieldTranslationRuleDTO, tableColumnInfo);
        } else if (TEMPORAL_SQL_TYPES.contains(recordFieldTranslationRuleDTO.getDataType())) {
            return validateTemporalMinMaxValues(recordFieldTranslationRuleDTO);
        }
        return true;
    }

    /**
     * Validates user overrides of min/max values are within the database's system limits.
     * If no user overrides are provided, method sets default min/max values matching the database's system limits.
     * @param recordFieldTranslationRuleDTO user provided translation rule
     * @return true for successful validation
     */
    private static boolean validateIntegralMinMaxValues(RecordFieldTranslationRuleDTO recordFieldTranslationRuleDTO) {
        String overrideMinValue = recordFieldTranslationRuleDTO.getMinValue();
        String overrideMaxValue = recordFieldTranslationRuleDTO.getMaxValue();

        Long minValue;
        Long maxValue;
        SQLTypeConstants sqlType = SQLTypeConstants.valueOf(recordFieldTranslationRuleDTO.getDataType());

        long minimumOfSQLType = (long) sqlType.getMinimumBySQLType();
        long maximumOfSQLType = (long) sqlType.getMaximumBySQLType();


        if (StringUtils.isBlank(overrideMinValue)) {
            minValue = minimumOfSQLType;
            recordFieldTranslationRuleDTO.setMinValue(minValue.toString());
        } else {
            minValue = Long.parseLong(overrideMinValue);
        }

        if (StringUtils.isBlank(overrideMaxValue)) {
            maxValue = maximumOfSQLType;
            recordFieldTranslationRuleDTO.setMaxValue(maxValue.toString());
        } else {
            maxValue = Long.parseLong(overrideMaxValue);
        }

        if (minValue < minimumOfSQLType) {
            recordFieldTranslationRuleDTO.setRuleValid(false);
            recordFieldTranslationRuleDTO.setValidationError(NUMERIC_VALUE_OUTSIDE_TERADATA_MINIMUM);
            return false;
        }

        if (maxValue > maximumOfSQLType) {
            recordFieldTranslationRuleDTO.setRuleValid(false);
            recordFieldTranslationRuleDTO.setValidationError(NUMERIC_VALUE_OUTSIDE_TERADATA_MAXIMUM);
            return false;
        }

        if (maxValue <= minValue) {
            recordFieldTranslationRuleDTO.setRuleValid(false);
            recordFieldTranslationRuleDTO.setValidationError(NUMERIC_MINIMUM_VALUE_GREATER_THAN_MAXIMUM_VALUE);
            return false;
        }

        return true;
    }

    /**
     * Validates user provided min max values of BigDecimal types (types with precision and scale, e.g. NUMBER, DECIMAL)
     * are within the column's limits as defined by the database set precision and scale.
     * If no min and max values are provided, the maximum and minimum boundaries are used as defined by the
     * precision and scale.
     * @param recordFieldTranslationRuleDTO user provided translation rule
     * @param tableColumnInfo column metadata from database
     * @return true for successful validation
     */
    private static boolean validateBigDecimalMinMaxValues(RecordFieldTranslationRuleDTO recordFieldTranslationRuleDTO, DBTableColumnMetadata tableColumnInfo) {
        SQLTypeConstants sqlType = SQLTypeConstants.valueOf(recordFieldTranslationRuleDTO.getDataType().toUpperCase());
        String overrideMinValue = recordFieldTranslationRuleDTO.getMinValue();
        String overrideMaxValue = recordFieldTranslationRuleDTO.getMaxValue();

        BigDecimal minValue;
        BigDecimal maxValue;

        Integer precision = tableColumnInfo.getPrecision();
        Integer scale = tableColumnInfo.getScale();

        BigDecimal minValuePossible;
        BigDecimal maxValuePossible;


        if ((precision == null || precision < 0) && (scale == null || scale < 0)) {
            maxValuePossible = (BigDecimal) sqlType.getMaximumBySQLType();
            minValuePossible = (BigDecimal) sqlType.getMinimumBySQLType();
        } else {
            if (precision == null || precision < 0) {
                // NUMBER types with wildcard (*) precision default to 38.
                precision = 38;
            }

            maxValuePossible = getMaxValueForScaleAndPrecision(precision, scale);
            minValuePossible = getMaxValueForScaleAndPrecision(precision, scale).negate();
        }

        if (StringUtils.isBlank(overrideMaxValue)) {
            maxValue = maxValuePossible;
            recordFieldTranslationRuleDTO.setMaxValue(maxValue.toString());
        } else {
            maxValue = new BigDecimal(overrideMaxValue);
        }

        if (StringUtils.isBlank(overrideMinValue)) {
            minValue = minValuePossible;
            recordFieldTranslationRuleDTO.setMinValue(minValue.toString());
        } else {
            minValue = new BigDecimal(overrideMinValue);
        }

        if (minValue.compareTo(minValuePossible) < 0) {
            recordFieldTranslationRuleDTO.setRuleValid(false);
            recordFieldTranslationRuleDTO.setValidationError(NUMERIC_VALUE_OUTSIDE_TERADATA_MINIMUM);
            return false;
        }

        if (maxValue.compareTo(maxValuePossible) > 0) {
            recordFieldTranslationRuleDTO.setRuleValid(false);
            recordFieldTranslationRuleDTO.setValidationError(NUMERIC_VALUE_OUTSIDE_TERADATA_MAXIMUM);
            return false;
        }

        if (maxValue.compareTo(minValue) < 0) {
            recordFieldTranslationRuleDTO.setRuleValid(false);
            recordFieldTranslationRuleDTO.setValidationError(NUMERIC_MINIMUM_VALUE_GREATER_THAN_MAXIMUM_VALUE);
            return false;
        }

        return true;
    }


    /**
     * Validates user overrides of min/max values are within the database's system limits.
     * If no user overrides are provided, method sets default min/max values matching the database's system limits.
     * @param recordFieldTranslationRuleDTO user provided translation rule
     * @return true for successful validation
     */
    private static boolean validateFloatMinMaxValues(RecordFieldTranslationRuleDTO recordFieldTranslationRuleDTO) {
        String overrideMaxValue = recordFieldTranslationRuleDTO.getMaxValue();
        String overrideMinValue = recordFieldTranslationRuleDTO.getMinValue();

        double minValue;
        double maxValue;

        double minimumOfSQLType = (Double) SQLTypeConstants.FLOAT.getMinimumBySQLType();
        double maximumOfSQLType = (Double) SQLTypeConstants.FLOAT.getMaximumBySQLType();

        if (StringUtils.isBlank(overrideMinValue)) {
            minValue = minimumOfSQLType;
            recordFieldTranslationRuleDTO.setMinValue(String.valueOf(minValue));
        } else {
            minValue = Double.parseDouble(overrideMinValue);
        }

        if (StringUtils.isBlank(overrideMaxValue)) {
            maxValue = maximumOfSQLType;
            recordFieldTranslationRuleDTO.setMaxValue(String.valueOf(maxValue));
        } else {
            maxValue = Double.parseDouble(overrideMaxValue);
        }

        if (minValue < minimumOfSQLType) {
            recordFieldTranslationRuleDTO.setRuleValid(false);
            recordFieldTranslationRuleDTO.setValidationError(NUMERIC_VALUE_OUTSIDE_TERADATA_MINIMUM);
            return false;
        }

        if (maxValue > maximumOfSQLType) {
            recordFieldTranslationRuleDTO.setRuleValid(false);
            recordFieldTranslationRuleDTO.setValidationError(NUMERIC_VALUE_OUTSIDE_TERADATA_MAXIMUM);
            return false;
        }

        if (maxValue < minValue) {
            recordFieldTranslationRuleDTO.setRuleValid(false);
            recordFieldTranslationRuleDTO.setValidationError(NUMERIC_MINIMUM_VALUE_GREATER_THAN_MAXIMUM_VALUE);
            return false;
        }

        return true;
    }

    /**
     * Each Temporal type uses a different class in its java representation. Method directs each Temporal type to
     * an appropriate method for validation.
     * @param recordFieldTranslationRuleDTO user provided translation rule
     * @return true for successful validation
     */
    private static boolean validateTemporalMinMaxValues(RecordFieldTranslationRuleDTO recordFieldTranslationRuleDTO) {
        switch (recordFieldTranslationRuleDTO.getDataType()) {
            case "DATE":
                return validateDateMinMaxValues(recordFieldTranslationRuleDTO);
            case "TIME":
                return validateTimeMinMaxValues(recordFieldTranslationRuleDTO);
            case "TIME_WITH_TIME_ZONE":
                return validateTimeWithTimeZoneMinMaxValues(recordFieldTranslationRuleDTO);
            case "TIMESTAMP":
                return validateTimestampMinMaxValues(recordFieldTranslationRuleDTO);
            case "TIMESTAMP_WITH_TIME_ZONE":
                return validateTimestampWithTimeZoneMinMaxValues(recordFieldTranslationRuleDTO);
            default:
                throw new IllegalArgumentException(">:(");
        }
    }

    /**
     * Validates user overrides of min/max values are within the database's system limits.
     * If no user overrides are provided, method sets default min/max values matching the database's system limits.
     * @param recordFieldTranslationRuleDTO user provided translation rule
     * @return true for a successful validation
     */
    private static boolean validateDateMinMaxValues(RecordFieldTranslationRuleDTO recordFieldTranslationRuleDTO) {
        String overrideMinValue = recordFieldTranslationRuleDTO.getMinValue();
        String overrideMaxValue = recordFieldTranslationRuleDTO.getMaxValue();
        String format = recordFieldTranslationRuleDTO.getFormat();

        if (format == null) {
            format = DATE_DEFAULT_FORMAT;
        }

        DateTimeFormatter formatter = DateTimeFormatter.ofPattern(format);

        LocalDate minValue;
        LocalDate maxValue;

        LocalDate minimumOfSQLType = (LocalDate) SQLTypeConstants.DATE.getMinimumBySQLType();
        LocalDate maximumOfSQLType = (LocalDate) SQLTypeConstants.DATE.getMaximumBySQLType();

        if (StringUtils.isBlank(overrideMinValue)) {
            minValue = minimumOfSQLType;
            recordFieldTranslationRuleDTO.setMinValue(formatter.format(minValue));
        } else {
            minValue = LocalDate.parse(overrideMinValue, formatter);
        }

        if (StringUtils.isBlank(overrideMaxValue)) {
            maxValue = maximumOfSQLType;
            recordFieldTranslationRuleDTO.setMaxValue(formatter.format(maxValue));
        } else {
            maxValue = LocalDate.parse(overrideMaxValue, formatter);
        }


        if (minValue.isBefore(minimumOfSQLType)) {
            recordFieldTranslationRuleDTO.setRuleValid(false);
            recordFieldTranslationRuleDTO.setValidationError(DATETIME_VALUE_OUTSIDE_TERADATA_MINIMUM);
            return false;
        }

        if (maxValue.isAfter(maximumOfSQLType)) {
            recordFieldTranslationRuleDTO.setRuleValid(false);
            recordFieldTranslationRuleDTO.setValidationError(DATETIME_VALUE_OUTSIDE_TERADATA_MAXIMUM);
            return false;
        }

        if (maxValue.isBefore(minValue)) {
            recordFieldTranslationRuleDTO.setRuleValid(false);
            recordFieldTranslationRuleDTO.setValidationError(DATETIME_MINIMUM_VALUE_GREATER_THAN_MAXIMUM_VALUE);
            return false;
        }

        return true;
    }

    /**
     * Validates user overrides of min/max values are within the database's system limits.
     * If no user overrides are provided, method sets default min/max values matching the database's system limits.
     * @param recordFieldTranslationRuleDTO user provided translation rule
     * @return boolean signifying a successful or failed validateTimeMinMaxValues
     */
    private static boolean validateTimeMinMaxValues(RecordFieldTranslationRuleDTO recordFieldTranslationRuleDTO) {
        String overrideMinValue = recordFieldTranslationRuleDTO.getMinValue();
        String overrideMaxValue = recordFieldTranslationRuleDTO.getMaxValue();
        String format = recordFieldTranslationRuleDTO.getFormat();

        if (format == null) {
            format = TIME_DEFAULT_FORMAT;
        }

        DateTimeFormatter formatter = DateTimeFormatter.ofPattern(format);

        LocalTime minValue;
        LocalTime maxValue;

        LocalTime minimumOfSQLType = (LocalTime) SQLTypeConstants.TIME.getMinimumBySQLType();
        LocalTime maximumOfSQLType = (LocalTime) SQLTypeConstants.TIME.getMaximumBySQLType();

        if (StringUtils.isBlank(overrideMinValue)) {
            minValue = minimumOfSQLType;
            recordFieldTranslationRuleDTO.setMinValue(formatter.format(minValue));
        } else {
            minValue = LocalTime.parse(overrideMinValue, formatter);
        }

        if (StringUtils.isBlank(overrideMaxValue)) {
            maxValue = maximumOfSQLType;
            recordFieldTranslationRuleDTO.setMaxValue(formatter.format(maxValue));
        } else {
            maxValue = LocalTime.parse(overrideMaxValue, formatter);
        }

        if (minValue.isBefore(minimumOfSQLType)) {
            recordFieldTranslationRuleDTO.setRuleValid(false);
            recordFieldTranslationRuleDTO.setValidationError(DATETIME_VALUE_OUTSIDE_TERADATA_MINIMUM);
            return false;
        }

        if (maxValue.isAfter(maximumOfSQLType)) {
            recordFieldTranslationRuleDTO.setRuleValid(false);
            recordFieldTranslationRuleDTO.setValidationError(DATETIME_VALUE_OUTSIDE_TERADATA_MAXIMUM);
            return false;
        }

        if (maxValue.isBefore(minValue)) {
            recordFieldTranslationRuleDTO.setRuleValid(false);
            recordFieldTranslationRuleDTO.setValidationError(DATETIME_MINIMUM_VALUE_GREATER_THAN_MAXIMUM_VALUE);
            return false;
        }

        return true;
    }


    /**
     * Validates user overrides of min/max values are within the database's system limits.
     * If no user overrides are provided, method sets default min/max values matching the database's system limits.
     * @param recordFieldTranslationRuleDTO user provided translation rule
     * @return boolean signifying a successful or failed validateTimeMinMaxValues
     */
    private static boolean validateTimeWithTimeZoneMinMaxValues(RecordFieldTranslationRuleDTO recordFieldTranslationRuleDTO) {
        String overrideMinValue = recordFieldTranslationRuleDTO.getMinValue();
        String overrideMaxValue = recordFieldTranslationRuleDTO.getMaxValue();
        String format = recordFieldTranslationRuleDTO.getFormat();

        if (format == null) {
            format = TIME_WITH_TIME_ZONE_DEFAULT_FORMAT;
        }

        DateTimeFormatter formatter = DateTimeFormatter.ofPattern(format);

        OffsetTime minValue;
        OffsetTime maxValue;

        OffsetTime minimumOfSQLType = (OffsetTime) SQLTypeConstants.TIME_WITH_TIME_ZONE.getMinimumBySQLType();
        OffsetTime maximumOfSQLType =  (OffsetTime) SQLTypeConstants.TIME_WITH_TIME_ZONE.getMaximumBySQLType();

        if (StringUtils.isBlank(overrideMinValue)) {
            minValue = minimumOfSQLType;
            recordFieldTranslationRuleDTO.setMinValue(formatter.format(minValue));

        } else {
            minValue = OffsetTime.parse(overrideMinValue, formatter);
        }

        if (StringUtils.isBlank(overrideMaxValue)) {
            maxValue = maximumOfSQLType;
            recordFieldTranslationRuleDTO.setMaxValue(formatter.format(maxValue));
        } else {
            maxValue = OffsetTime.parse(overrideMaxValue, formatter);
        }

        if (minValue.isBefore(minimumOfSQLType)) {
            recordFieldTranslationRuleDTO.setRuleValid(false);
            recordFieldTranslationRuleDTO.setValidationError(DATETIME_VALUE_OUTSIDE_TERADATA_MINIMUM);
            return false;
        }

        if (maxValue.isAfter(maximumOfSQLType)) {
            recordFieldTranslationRuleDTO.setRuleValid(false);
            recordFieldTranslationRuleDTO.setValidationError(DATETIME_VALUE_OUTSIDE_TERADATA_MAXIMUM);
            return false;
        }

        if (maxValue.isBefore(minValue)) {
            recordFieldTranslationRuleDTO.setRuleValid(false);
            recordFieldTranslationRuleDTO.setValidationError(DATETIME_MINIMUM_VALUE_GREATER_THAN_MAXIMUM_VALUE);
            return false;
        }

        return true;
    }

    /**
     * Validates user overrides of min/max values are within the database's system limits. User min/max values may
     * be represented as a long for epoch milliseconds or a string representation of the Timestamp.
     * If no user overrides are provided, method sets default min/max values matching the database's system limits.
     * @param recordFieldTranslationRuleDTO user provided translation rule
     * @return boolean signifying a successful or failed validateTimeMinMaxValues
     */
    private static boolean validateTimestampMinMaxValues(RecordFieldTranslationRuleDTO recordFieldTranslationRuleDTO) {
        String format = recordFieldTranslationRuleDTO.getFormat();
        if (StringUtils.isBlank(format)) {
            format = TIMESTAMP_DEFAULT_FORMAT;
        }
        DateTimeFormatter formatter = DateTimeFormatter.ofPattern(format);

        Instant minValue = readInstantValue(recordFieldTranslationRuleDTO.getMinValue(), format, true);
        if (StringUtils.isBlank(recordFieldTranslationRuleDTO.getMinValue())) {
            OffsetDateTime offsetDateTime = minValue.atOffset(ZoneOffset.UTC);
            recordFieldTranslationRuleDTO.setMinValue(formatter.format(offsetDateTime));
        }

        Instant maxValue = readInstantValue(recordFieldTranslationRuleDTO.getMaxValue(), format, false);
        if (StringUtils.isBlank(recordFieldTranslationRuleDTO.getMaxValue())) {
            OffsetDateTime offsetDateTime = maxValue.atOffset(ZoneOffset.UTC);
            recordFieldTranslationRuleDTO.setMaxValue(formatter.format(offsetDateTime));
        }

        Instant minimumOfSQLType = (Instant) SQLTypeConstants.TIMESTAMP.getMinimumBySQLType();
        Instant maximumOfSQLType = (Instant) SQLTypeConstants.TIMESTAMP.getMaximumBySQLType();

        if (minValue.isBefore(minimumOfSQLType)) {
            recordFieldTranslationRuleDTO.setRuleValid(false);
            recordFieldTranslationRuleDTO.setValidationError(DATETIME_VALUE_OUTSIDE_TERADATA_MINIMUM);
            return false;
        }

        if (maxValue.isAfter(maximumOfSQLType)) {
            recordFieldTranslationRuleDTO.setRuleValid(false);
            recordFieldTranslationRuleDTO.setValidationError(DATETIME_VALUE_OUTSIDE_TERADATA_MAXIMUM);
            return false;
        }

        if (maxValue.isBefore(minValue)) {
            recordFieldTranslationRuleDTO.setRuleValid(false);
            recordFieldTranslationRuleDTO.setValidationError(DATETIME_MINIMUM_VALUE_GREATER_THAN_MAXIMUM_VALUE);
            return false;
        }
        return true;
    }

    /**
     * Validates user overrides of min/max values are within the database's system limits.
     * If no user overrides are provided, method sets default min/max values matching the database's system limits.
     * @param recordFieldTranslationRuleDTO user provided translation rule
     * @return boolean signifying a successful or failed validateTimeMinMaxValues
     */
    private static boolean validateTimestampWithTimeZoneMinMaxValues(RecordFieldTranslationRuleDTO recordFieldTranslationRuleDTO) {
        String overrideMinValue = recordFieldTranslationRuleDTO.getMinValue();
        String overrideMaxValue = recordFieldTranslationRuleDTO.getMaxValue();
        String format = recordFieldTranslationRuleDTO.getFormat();

        if (format == null) {
            format = TIMESTAMP_WITH_TIME_ZONE_DEFAULT_FORMAT;
        }

        DateTimeFormatter formatter = DateTimeFormatter.ofPattern(format);

        OffsetDateTime minValue;
        OffsetDateTime maxValue;

        OffsetDateTime minimumOfSQLType = (OffsetDateTime) SQLTypeConstants.TIMESTAMP_WITH_TIME_ZONE.getMinimumBySQLType();
        OffsetDateTime maximumOfSQLType = (OffsetDateTime) SQLTypeConstants.TIMESTAMP_WITH_TIME_ZONE.getMaximumBySQLType();

        if (StringUtils.isBlank(overrideMinValue)) {
            minValue = minimumOfSQLType;
            recordFieldTranslationRuleDTO.setMinValue(formatter.format(minValue));
        } else {
            minValue = OffsetDateTime.parse(overrideMinValue, formatter);
        }

        if (StringUtils.isBlank(overrideMaxValue)) {
            maxValue = maximumOfSQLType;
            recordFieldTranslationRuleDTO.setMaxValue(formatter.format(maxValue));
        } else {
            maxValue = OffsetDateTime.parse(overrideMaxValue, formatter);
        }

        if (minValue.isBefore(minimumOfSQLType)) {
            recordFieldTranslationRuleDTO.setRuleValid(false);
            recordFieldTranslationRuleDTO.setValidationError(DATETIME_VALUE_OUTSIDE_TERADATA_MINIMUM);
            return false;
        }

        if (maxValue.isAfter(maximumOfSQLType)) {
            recordFieldTranslationRuleDTO.setRuleValid(false);
            recordFieldTranslationRuleDTO.setValidationError(DATETIME_VALUE_OUTSIDE_TERADATA_MAXIMUM);
            return false;
        }

        if (maxValue.isBefore(minValue)) {
            recordFieldTranslationRuleDTO.setRuleValid(false);
            recordFieldTranslationRuleDTO.setValidationError(DATETIME_MINIMUM_VALUE_GREATER_THAN_MAXIMUM_VALUE);
            return false;
        }

        return true;
    }

    /**
     * Helper method to readInstantValues from either a long representing epoch milliseconds or as a string
     * @param strValue string representation of the value to be read
     * @param format format used to read string representations of a timestamp (not epoch milliseconds)
     * @param isMinValue used to return the appropriate default
     * @return Instant of the read timestamp or Instant of a default (min or max) if the provided value was null
     */
    private static Instant readInstantValue(String strValue, String format, boolean isMinValue) {
        if (!StringUtils.isBlank(strValue)) {
            try {
                return Instant.ofEpochMilli(Long.parseLong(strValue));
            } catch (NumberFormatException e) {
                if (StringUtils.isBlank(format)) {
                    format = TIMESTAMP_DEFAULT_FORMAT;
                }

                DateTimeFormatter formatter = DateTimeFormatter.ofPattern(format);

                return LocalDateTime.parse(strValue, formatter).atZone(ZoneId.of("UTC")).toInstant();
            }
        } else {
            if (isMinValue) {
                return (Instant) SQLTypeConstants.TIMESTAMP.getMinimumBySQLType();
            } else {
                return (Instant) SQLTypeConstants.TIMESTAMP.getMaximumBySQLType();
            }
        }
    }


    /**
     * Returns the maximum value for the given scale and precision
     * @param scale Scale of a numeric DB column
     * @param precision Precision of a numeric DB column
     * @return Maximum value
     */
    private static BigDecimal getMaxValueForScaleAndPrecision(Integer precision, Integer scale) {
        // this block deals with negative (or missing) precisions which are symptomatic to NUMBER SQL-type
        if (precision == null || precision <= 0) {
            return BigDecimalConstants.NUMBER_MAXIMUM;
        }

        // an example:
        // DECIMAL(3,2) has the range is -9.99 through 9.99
        // this func (given precision=3 and scale=2) will return 9.99
        // the minimum value can be obtained by negating (* -1.0) the maximum value
        return BigDecimal.TEN.pow(precision-scale, MathContext.DECIMAL128)
                .subtract(BigDecimal.TEN.pow(-scale, MathContext.DECIMAL128));
    }

}
