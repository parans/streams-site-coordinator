package com.teradata.streams.sitecoordinator.controllers;


import com.teradata.streams.common.dto.ErrorDTO;
import com.teradata.streams.sitecoordinator.exceptions.*;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.validation.ObjectError;
import org.springframework.web.bind.MethodArgumentNotValidException;
import org.springframework.web.bind.annotation.ControllerAdvice;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.context.request.WebRequest;

import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Date;
import java.util.List;
import java.util.stream.Collectors;

@ControllerAdvice
public class CustomExceptionHandler {
    Logger logger = LoggerFactory.getLogger(CustomExceptionHandler.class);

    /**
     * Error Handler for Validation failures
     */
    @ExceptionHandler(value = {MethodArgumentNotValidException.class})
    protected ResponseEntity<Object> handleMethodArgumentNotValid(MethodArgumentNotValidException ex) {
        logger.warn("Validation Rules failure", ex);
        // @TODO Add this error to metrics monitoring
        ErrorDTO errorDTO = new ErrorDTO();
        errorDTO.setTimestamp(new Date());
        errorDTO.setMessage("Schema Validation Error");
        List<String> details = ex.getAllErrors()
                .stream()
                .map(ObjectError::getDefaultMessage)
                .collect(Collectors.toList());
        errorDTO.setDetails(details);

        return new ResponseEntity<>(errorDTO, HttpStatus.BAD_REQUEST);

    }

    @ExceptionHandler(value
            = {SQLException.class, RuntimeException.class,
            AssertionError.class, InterruptedException.class, Throwable.class})
    protected ResponseEntity<Object> handleRequestProcessingException(
            Throwable throwable, WebRequest request) {
        logger.warn("Request Processing Error", throwable);
        // @TODO Add this error to metrics monitoring

        String message = throwable.getCause() == null ? throwable.getMessage() :
                String.format("%s (%s)", throwable.getMessage(), throwable.getCause().getLocalizedMessage());
        ErrorDTO errorDTO = new ErrorDTO();
        errorDTO.setTimestamp(new Date());
        errorDTO.setMessage(message);
        return new ResponseEntity<>(errorDTO, HttpStatus.BAD_REQUEST);
    }


    @ExceptionHandler(value
            = {InvalidConfigException.class, CapacityException.class, IngestExecutionException.class,
            InvalidWorkerStateException.class, InvalidStreamStateException.class})
    protected ResponseEntity<Object> handleApplicationErrors(
            Throwable throwable, WebRequest request) {
        logger.warn("Request Processing Error", throwable);
        // @TODO Add this error to metrics monitoring


        ErrorDTO errorDTO = new ErrorDTO();
        errorDTO.setTimestamp(new Date());
        errorDTO.setMessage(throwable.getLocalizedMessage());
        errorDTO.setDetails(new ArrayList<>(){{
            this.add("Exception: "+ throwable.getClass().getSimpleName());
            if(throwable.getStackTrace()!=null){
                StackTraceElement stackTraceElement = throwable.getStackTrace()[0];
                this.add(String.format("Code location: %s -> %s() [ line - %s ]",stackTraceElement.getClassName(),stackTraceElement.getMethodName(),stackTraceElement.getLineNumber()));
            }
        }});
        return new ResponseEntity<>(errorDTO, HttpStatus.BAD_REQUEST);
    }

}