package com.teradata.streams.sitecoordinator.controllers;


import com.teradata.streams.common.dto.ErrorDTO;
import com.teradata.streams.sitecoordinator.exceptions.InvalidConfigException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.http.converter.HttpMessageNotReadableException;
import org.springframework.validation.ObjectError;
import org.springframework.web.bind.MethodArgumentNotValidException;
import org.springframework.web.bind.annotation.ControllerAdvice;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.context.request.WebRequest;
import org.springframework.web.servlet.mvc.method.annotation.ResponseEntityExceptionHandler;

import java.sql.SQLException;
import java.util.Date;
import java.util.List;
import java.util.stream.Collectors;

@ControllerAdvice
public class CustomExceptionHandler extends ResponseEntityExceptionHandler {
    Logger logger = LoggerFactory.getLogger(CustomExceptionHandler.class);

    /**
     * Error Handler for Validation failures
     */
    @Override
    protected ResponseEntity<Object> handleMethodArgumentNotValid(MethodArgumentNotValidException ex,
                                                                  HttpHeaders headers,
                                                                  HttpStatus status, WebRequest request) {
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
            = {InvalidConfigException.class, SQLException.class, RuntimeException.class,
            AssertionError.class, InterruptedException.class,Throwable.class})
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

}