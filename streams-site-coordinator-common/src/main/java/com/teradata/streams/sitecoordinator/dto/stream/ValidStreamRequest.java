package com.teradata.streams.sitecoordinator.dto.stream;


import javax.validation.Constraint;
import javax.validation.Payload;
import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;

@Constraint(validatedBy = ValidatorStreamRequest.class)
@Target({ElementType.TYPE})
@Retention(RetentionPolicy.RUNTIME)
public @interface ValidStreamRequest {
    String message() default "{com.teradata.streams.sitecoordinator.dto}";

    Class<?>[] groups() default {};

    Class<? extends Payload>[] payload() default {};

}