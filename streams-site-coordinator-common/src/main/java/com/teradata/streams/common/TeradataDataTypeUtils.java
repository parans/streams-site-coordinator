package com.teradata.streams.common;

public  class TeradataDataTypeUtils {

    private TeradataDataTypeUtils() {
    }

    // CHAR
    public static boolean isCharacterType(String type) {
        return (
            "CHAR".equalsIgnoreCase(type)
        );
    }

    // INT, INTEGER
    public static boolean isIntegerType(String type) {
        return (
            "INT".equalsIgnoreCase(type) ||
            "INTEGER".equalsIgnoreCase(type)
        );
    }

    // NUMERIC, DECIMAL, DEC
    public static boolean isDecimalType(String type) {
        return (
            "DECIMAL".equalsIgnoreCase(type) ||
            "DEC".equalsIgnoreCase(type) ||
            "NUMERIC".equalsIgnoreCase(type)
        );
    }

        // FLOAT, REAL, DOUBLE PRECISION
    public static boolean isFloatType(String type) {
        return (
            "FLOAT".equalsIgnoreCase(type) ||
            "REAL".equalsIgnoreCase(type) ||
            "DOUBLE PRECISION".equalsIgnoreCase(type)
        );
    }

    public static boolean isVariableLengthType(String type) {
        return(
            "CHAR".equalsIgnoreCase(type) ||
            "VARCHAR".equalsIgnoreCase(type) ||
            "CLOB".equalsIgnoreCase(type)
        );
    }

    /**
     *  returns the number of bytes per character for the given characterType
=     * @param characterType - Unicode or LATIN etc
     * @return the number of characters per byte
     * @see help documentation for the character types is defined in help character type documentation in https://docs.teradata.com/r/Fs1l1bqzqbnO0oVqjSVP5g/le8JCZbXXgZF0o_RLCvGXw
     *  length of each character type is mentioned in https://docs.teradata.com/r/S0Fw2AVH8ff3MDA0wDOHlQ/0exU595O8Zoczcvk7V4bpQ
     */
    public static int bytesPerCharacter(int characterType) {

        switch(characterType) {
            case 1:  // LATIN
                return 1;

            case 2: // UNICODE
            case 3: // GRAPHIC
            case 4: // KANJIJIS
                return 2;	

            case 5:  // KANJI1, which is deprecated
            default:
                throw new IllegalArgumentException("Unsupported character type: " + characterType);
	    }
    }

    /**
    * convert to string version of datatype from the short code returned by teradata help method 
    * @param dataTypeCode the data type code as defined in teradata doc https://docs.teradata.com/r/Fs1l1bqzqbnO0oVqjSVP5g/DKiG3pSgNU3cu_9uZhFcVA
    * @return String version of the dataTypeCode
    */
    public static String getDataTypeFromDataTypeCode(String dataTypeCode) {

        switch(dataTypeCode) {

            case "++":
                return "TD_ANYTYPE";

            case "A1":
                return "ARRAY";
            
            case "AN":
                return "ARRAY";

            case "I8":
                return "BIGINT";
            
            case "BO":
                return "BLOB";

            case "BF":
                return "BYTE";

            case "I1":
                return "BYTEINT";
            
            case "BV":
                return "BYTE VARYING";
            
            case "CF":
                return "CHAR";
            
            case "CV":
                return "VARCHAR";
            
            case "CO":
                return "CLOB";

            case "D":
                return "DECIMAL";
            
            case "DA":
                return "DATE";
            
            case "F":
                return "FLOAT";
            
            case "I":
                return "INTEGER";
            
            case "DY":
                return "INTERVAL DAY";
            
            case "DH":
                return "INTERVAL DAY TO HOUR";
            
            case "DM":
                return "INTERVAL DAY TO MINUTE";
            
            case "DS":
                return "INTERVAL DAY TO SECOND";
            
            case "HR":
                return "INTERVAL HOUR";
            
            case "HM":
                return "INTERVAL HOUR TO MINUTE";

            case "HS":
                return "INTERVAL HOUR TO SECOND";

            case "MI":
                return "INTERVAL MINUTE";

            case "MS":
                return "INTERVAL MINUTE TO SECOND";

            case "MO":
                return "INTERVAL MONTH";

            case "SC":
                return "INTERVAL SECOND";

            case "YR":
                return "INTERVAL YEAR";
            
            case "YM":
                return "INTERVAL YEAR TO MONTH";

            case "N":
                return "NUMBER";

            case "PD":
                return "PERIOD DATE";

            case "PT":
                return  "PERIOD TIME";

            case "PZ":
                return "PERIOD TIME WITH TIME ZONE";
            
            case "PS":
                return "PERIOD TIMESTAMP WITH TIMEZONE";

            case "I2":
                return "SMALLINT";

            case "AT":
                return "TIME";

            case "TS":
                return "TIMESTAMP";

            case "TZ":
                return "TIME WITH TIME ZONE";

            case "SZ":
                return "TIMESTAMP WITH TIME ZONE";

            case "UT":
                return "USER-DEFINED TYPE";
            
            case "XM":
                return "XML";

            default:
                return "UNKNOWN";
        }
    }

    /**
     * returns the precision of the data type
     * @param dataType the teradata datatype
     * @param decimalTotalDigits the total number of digits returned by the help method
     * @param decimalFractionDigits the number of fractional digits returned by the help method
     * @return the precision of the data type
     */
    public static Integer getPrecision(String dataType, int decimalTotalDigits, int decimalFractionDigits) {

        switch (dataType) {

            // for decimal and numeric types the precision is the total number of digits
            case "DECIMAL":
            case "DEC":
                return decimalTotalDigits;            

            // in numeric type -128 represents wild card eg NUMBER(*,*)
            // in that case return null so that worker can use the default precision
            case "NUMBER":
            case "NUMERIC":
                if(decimalTotalDigits != -128) {
                    return decimalTotalDigits;
                } else {
                    return null;
                }


            case "TIME":
            case "TIME WITH TIME ZONE":
            case "TIMESTAMP":
            case "TIMESTAMP WITH TIME ZONE":

                // in case of TIME, TIMESTAMP, TIME WITH TIME ZONE, TIMESTAMP WITH TIME ZONE
                // the precision is the number of digits in the fractional part
                //, e.g. 0 is down to the second precision, 
                // 3 is down to the millisecond.  Ranges from 0-6.
                return decimalFractionDigits;

            default:
                // for other types , the precision and scale are essentially null
                return null;
        }
    }

    /**
     * returns the scale for the data type
     * @param dataType teradata data type
     * @param decimalFractionDigits the number of fractional digits returned by the help method
     * @return the scale for the data type
     */
    public static Integer getScale(String dataType, int decimalFractionDigits) {

        switch (dataType) {
            // for decimal and numeric types the scale is the total number of fractional digits
            case "DECIMAL":
            case "DEC":
                return decimalFractionDigits;            


            // in numeric type -128 represents wild card eg NUMBER(*,*)
            // in that case return null so that worker can use the default precision
            case "NUMBER":
            case "NUMERIC":
                
                if(decimalFractionDigits != -128) {
                    return decimalFractionDigits;
                } else {
                    return null;
                }

            default:
                // for other types scale is essentially null
                return null;
        }
    }
}
