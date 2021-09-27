package com.teradata.streams.sitecoordinator.constants;

import java.math.BigDecimal;

public final class BigDecimalConstants {

    private BigDecimalConstants(){}
    public static final BigDecimal DECIMAL_MAX = BigDecimal.TEN.pow(38).subtract(BigDecimal.ONE);
    public static final BigDecimal DECIMAL_MIN = DECIMAL_MAX.negate();
    public static final BigDecimal NUMBER_MAXIMUM =  BigDecimal.TEN.pow(125).subtract(BigDecimal.ONE);
    public static final BigDecimal NUMBER_MINIMUM =  NUMBER_MAXIMUM.negate();

    public static BigDecimal getDecimalMax() {
        return DECIMAL_MAX;
    }

    public static BigDecimal getDecimalMin() {
        return DECIMAL_MIN;
    }

    public static BigDecimal getNumberMax() {
        return NUMBER_MAXIMUM;
    }

    public static BigDecimal getNumberMin() {
        return NUMBER_MINIMUM;
    }
}
