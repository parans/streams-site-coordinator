package com.teradata.streams.common;

import static org.junit.jupiter.api.Assertions.*;

import org.junit.Test;

public class TeradataDataTypeUtilsTest {
    @Test
    public void testIsCharacterTypeReturnsTrue() {
        assertTrue(TeradataDataTypeUtils.isCharacterType("CHAR"));
    }

    @Test
    public void testIsCharacterTypeReturnTrueForInvalidTypes() {
        assertFalse(TeradataDataTypeUtils.isCharacterType("INTEGER"));
    }

    @Test
    public void testIsIntegerTypeReturnsTrue() {
        assertTrue(TeradataDataTypeUtils.isIntegerType("INT"));
        assertTrue(TeradataDataTypeUtils.isIntegerType("INTEGER"));
    }

    @Test
    public void testIsIntegerTypeReturnTrueForInvalidTypes() {
        assertFalse(TeradataDataTypeUtils.isIntegerType("CHAR"));
        assertFalse(TeradataDataTypeUtils.isIntegerType("DECIMAL"));
    }

    @Test
    public void testIsDecimalTypeReturnsTrue() {
        assertTrue(TeradataDataTypeUtils.isDecimalType("DECIMAL"));
        assertTrue(TeradataDataTypeUtils.isDecimalType("DEC"));
        assertTrue(TeradataDataTypeUtils.isDecimalType("NUMERIC"));

    }

    @Test
    public void testIsDecimalTypeReturnTrueForInvalidTypes() {
        assertFalse(TeradataDataTypeUtils.isDecimalType("CHAR"));
        assertFalse(TeradataDataTypeUtils.isDecimalType("INTEGER"));
    }

    @Test
    public void testIsFloatTypeReturnsTrue() {
        assertTrue(TeradataDataTypeUtils.isFloatType("FLOAT"));
        assertTrue(TeradataDataTypeUtils.isFloatType("REAL"));
        assertTrue(TeradataDataTypeUtils.isFloatType("DOUBLE PRECISION"));

    }

    @Test
    public void testIsFloatTypeReturnTrueForInvalidTypes() {
        assertFalse(TeradataDataTypeUtils.isFloatType("CHAR"));
        assertFalse(TeradataDataTypeUtils.isFloatType("INTEGER"));
    }

    @Test
    public void testIsVariableLengthTypeReturnsTrue() {
        assertTrue(TeradataDataTypeUtils.isVariableLengthType("CHAR"));
        assertTrue(TeradataDataTypeUtils.isVariableLengthType("VARCHAR"));
        assertTrue(TeradataDataTypeUtils.isVariableLengthType("CLOB"));
    }

    @Test
    public void testIsVariableLengthTypeReturnTrueForInvalidTypes() {
        assertFalse(TeradataDataTypeUtils.isVariableLengthType("FLOAT"));
        assertFalse(TeradataDataTypeUtils.isVariableLengthType("INTEGER"));
        assertFalse(TeradataDataTypeUtils.isVariableLengthType("DECIMAL"));
    }

    @Test
    public void testBytesPerCharacterForVariousTypes() {
        // 1 is LATIN, 2 is UNICODE and so on.
        assertEquals(1, TeradataDataTypeUtils.bytesPerCharacter(1));
        assertEquals(2, TeradataDataTypeUtils.bytesPerCharacter(2));
        assertEquals(2, TeradataDataTypeUtils.bytesPerCharacter(3));
        assertEquals(2, TeradataDataTypeUtils.bytesPerCharacter(4));

        assertThrows(IllegalArgumentException.class, () -> TeradataDataTypeUtils.bytesPerCharacter(5));
        assertThrows(IllegalArgumentException.class, () -> TeradataDataTypeUtils.bytesPerCharacter(6));
    }

    @Test
    public void testGetPrecisionForDecimal() {

        // for decimal types the precision is value passed in decimalTotalDigits
        String dataType = "DECIMAL";
        int decimalTotalDigits = 1;
        int decimalFractionDigits = 2;
        assertEquals(decimalTotalDigits, TeradataDataTypeUtils.getPrecision(dataType, decimalTotalDigits, decimalFractionDigits));


         dataType = "DEC";
        assertEquals(decimalTotalDigits, TeradataDataTypeUtils.getPrecision(dataType, decimalTotalDigits, decimalFractionDigits));
    }

    @Test
    public void testGetPrecisionForNUMBER() {

        // for number types the precision is value passed in decimalTotalDigits
        String dataType = "NUMBER";
        int decimalTotalDigits = 1;
        int decimalFractionDigits = 2;
        assertEquals(decimalTotalDigits, TeradataDataTypeUtils.getPrecision(dataType, decimalTotalDigits, decimalFractionDigits));


        dataType = "NUMERIC";
        assertEquals(decimalTotalDigits, TeradataDataTypeUtils.getPrecision(dataType, decimalTotalDigits, decimalFractionDigits));

        // if the decimalTotalDigits is -128, then we expect a null value tp be returned
        decimalTotalDigits = -128;
        assertEquals(null, TeradataDataTypeUtils.getPrecision(dataType, decimalTotalDigits, decimalFractionDigits));
    }

    @Test
    public void testGetPrecisionForTimeDataType() {

        // for time types the precision is value passed in decimalFractionDigits
        String dataType = "TIME";
        int decimalTotalDigits = 1;
        int decimalFractionDigits = 2;
        assertEquals(decimalFractionDigits, TeradataDataTypeUtils.getPrecision(dataType, decimalTotalDigits, decimalFractionDigits));

        dataType = "TIME WITH TIME ZONE";
        assertEquals(decimalFractionDigits, TeradataDataTypeUtils.getPrecision(dataType, decimalTotalDigits, decimalFractionDigits));

        dataType = "TIMESTAMP";
        assertEquals(decimalFractionDigits, TeradataDataTypeUtils.getPrecision(dataType, decimalTotalDigits, decimalFractionDigits));


        dataType = "TIMESTAMP WITH TIME ZONE";
        assertEquals(decimalFractionDigits, TeradataDataTypeUtils.getPrecision(dataType, decimalTotalDigits, decimalFractionDigits));
    }

    @Test
    public void testGetPrecisionForInvalidDatatype() {

        int decimalTotalDigits = 1;
        int decimalFractionDigits = 2;
        assertEquals(null, TeradataDataTypeUtils.getPrecision("INT", decimalTotalDigits, decimalFractionDigits));
        assertEquals(null, TeradataDataTypeUtils.getPrecision("FLOAT", decimalTotalDigits, decimalFractionDigits));
        assertEquals(null, TeradataDataTypeUtils.getPrecision("BLOB", decimalTotalDigits, decimalFractionDigits));
        assertEquals(null, TeradataDataTypeUtils.getPrecision("Unknown", decimalTotalDigits, decimalFractionDigits));
    }

    @Test
    public void testGetScaleForDecimal() {

        // for number types the precision is value passed in decimalTotalDigits
        String dataType = "DECIMAL";
        int decimalFractionDigits = 2;
        assertEquals(decimalFractionDigits, TeradataDataTypeUtils.getScale(dataType, decimalFractionDigits));


        dataType = "DEC";
        assertEquals(decimalFractionDigits, TeradataDataTypeUtils.getScale(dataType, decimalFractionDigits));
    }

    @Test
    public void testGetScaleForNUMBER() {

        // for number types the precision is value passed in decimalTotalDigits
        String dataType = "NUMBER";
        int decimalFractionDigits = 2;
        assertEquals(decimalFractionDigits, TeradataDataTypeUtils.getScale(dataType, decimalFractionDigits));


        dataType = "NUMERIC";
        assertEquals(decimalFractionDigits, TeradataDataTypeUtils.getScale(dataType, decimalFractionDigits));

        // if the decimalTotalDigits is -128, then we expect a null value tp be returned
        decimalFractionDigits = -128;
        assertEquals(null, TeradataDataTypeUtils.getScale(dataType, decimalFractionDigits));
    }
    
    @Test
    public void testGetScaleForInvalidDatatype() {

        int decimalFractionDigits = 2;
        assertEquals(null, TeradataDataTypeUtils.getScale("INT", decimalFractionDigits));
        assertEquals(null, TeradataDataTypeUtils.getScale("FLOAT", decimalFractionDigits));
        assertEquals(null, TeradataDataTypeUtils.getScale("BLOB", decimalFractionDigits));
        assertEquals(null, TeradataDataTypeUtils.getScale("Unknown", decimalFractionDigits));
    }


    @Test
    public void testGetDataTypeFromDataTypeCode() {

        assertEquals("TD_ANYTYPE", TeradataDataTypeUtils.getDataTypeFromDataTypeCode("++"));
        
        assertEquals("ARRAY", TeradataDataTypeUtils.getDataTypeFromDataTypeCode("A1"));
        assertEquals("ARRAY", TeradataDataTypeUtils.getDataTypeFromDataTypeCode("AN"));


        assertEquals("BIGINT", TeradataDataTypeUtils.getDataTypeFromDataTypeCode("I8"));
        assertEquals("BLOB", TeradataDataTypeUtils.getDataTypeFromDataTypeCode("BO"));

        assertEquals("BYTE", TeradataDataTypeUtils.getDataTypeFromDataTypeCode("BF"));
        assertEquals("BYTEINT", TeradataDataTypeUtils.getDataTypeFromDataTypeCode("I1"));
        assertEquals("BYTE VARYING", TeradataDataTypeUtils.getDataTypeFromDataTypeCode("BV"));

        assertEquals("CHAR", TeradataDataTypeUtils.getDataTypeFromDataTypeCode("CF"));
        assertEquals("VARCHAR", TeradataDataTypeUtils.getDataTypeFromDataTypeCode("CV"));
        assertEquals("CLOB", TeradataDataTypeUtils.getDataTypeFromDataTypeCode("CO"));
        assertEquals("DECIMAL", TeradataDataTypeUtils.getDataTypeFromDataTypeCode("D"));


        assertEquals("DATE", TeradataDataTypeUtils.getDataTypeFromDataTypeCode("DA"));
        assertEquals("FLOAT", TeradataDataTypeUtils.getDataTypeFromDataTypeCode("F"));
        assertEquals("INTEGER", TeradataDataTypeUtils.getDataTypeFromDataTypeCode("I"));

        assertEquals("INTERVAL DAY", TeradataDataTypeUtils.getDataTypeFromDataTypeCode("DY"));
        assertEquals("INTERVAL DAY TO HOUR", TeradataDataTypeUtils.getDataTypeFromDataTypeCode("DH"));
        assertEquals("INTERVAL DAY TO MINUTE", TeradataDataTypeUtils.getDataTypeFromDataTypeCode("DM"));

        assertEquals("INTERVAL DAY TO SECOND", TeradataDataTypeUtils.getDataTypeFromDataTypeCode("DS"));
        assertEquals("INTERVAL MINUTE", TeradataDataTypeUtils.getDataTypeFromDataTypeCode("MI"));
        assertEquals("INTERVAL MINUTE TO SECOND", TeradataDataTypeUtils.getDataTypeFromDataTypeCode("MS"));

        assertEquals("INTERVAL MONTH", TeradataDataTypeUtils.getDataTypeFromDataTypeCode("MO"));
        assertEquals("INTERVAL SECOND", TeradataDataTypeUtils.getDataTypeFromDataTypeCode("SC"));
        assertEquals("INTERVAL YEAR", TeradataDataTypeUtils.getDataTypeFromDataTypeCode("YR"));


        assertEquals("INTERVAL YEAR TO MONTH", TeradataDataTypeUtils.getDataTypeFromDataTypeCode("YM"));
        assertEquals("NUMBER", TeradataDataTypeUtils.getDataTypeFromDataTypeCode("N"));
        assertEquals("PERIOD DATE", TeradataDataTypeUtils.getDataTypeFromDataTypeCode("PD"));


        assertEquals("PERIOD TIME", TeradataDataTypeUtils.getDataTypeFromDataTypeCode("PT"));
        assertEquals("PERIOD TIME WITH TIME ZONE", TeradataDataTypeUtils.getDataTypeFromDataTypeCode("PZ"));
        assertEquals("PERIOD TIMESTAMP WITH TIMEZONE", TeradataDataTypeUtils.getDataTypeFromDataTypeCode("PS"));

        assertEquals("SMALLINT", TeradataDataTypeUtils.getDataTypeFromDataTypeCode("I2"));
        assertEquals("TIME", TeradataDataTypeUtils.getDataTypeFromDataTypeCode("AT"));
        assertEquals("TIMESTAMP", TeradataDataTypeUtils.getDataTypeFromDataTypeCode("TS"));
        assertEquals("TIME WITH TIME ZONE", TeradataDataTypeUtils.getDataTypeFromDataTypeCode("TZ"));

        assertEquals("USER-DEFINED TYPE", TeradataDataTypeUtils.getDataTypeFromDataTypeCode("UT"));
        assertEquals("XML", TeradataDataTypeUtils.getDataTypeFromDataTypeCode("XM"));
        assertEquals("UNKNOWN", TeradataDataTypeUtils.getDataTypeFromDataTypeCode("+++"));
    }
}
