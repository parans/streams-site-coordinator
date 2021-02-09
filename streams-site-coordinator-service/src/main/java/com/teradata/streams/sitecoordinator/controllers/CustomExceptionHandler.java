package com.teradata.streams.sitecoordinator.controllers;


import com.teradata.streams.common.dto.ErrorDTO;
import com.teradata.streams.sitecoordinator.exceptions.InvalidConfigException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.MethodArgumentNotValidException;
import org.springframework.web.bind.annotation.ControllerAdvice;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.context.request.WebRequest;
import org.springframework.web.servlet.mvc.method.annotation.ResponseEntityExceptionHandler;

import java.util.Date;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

@ControllerAdvice
public class CustomExceptionHandler extends ResponseEntityExceptionHandler {
    Logger logger = LoggerFactory.getLogger(CustomExceptionHandler.class);

    // error handle for @Valid
    @Override
    protected ResponseEntity<Object> handleMethodArgumentNotValid(MethodArgumentNotValidException ex,
                                                                  HttpHeaders headers,
                                                                  HttpStatus status, WebRequest request) {
        logger.error("Invalid Request");
        // @TODO Add this error to metrics monitoring

        ErrorDTO errorDTO = new ErrorDTO();
        errorDTO.setTimestamp(new Date());
        errorDTO.setMessage("Schema Validation Error");
        List<String> details = ex.getAllErrors()
                .stream()
                .map(x -> x.getDefaultMessage())
                .collect(Collectors.toList());
        errorDTO.setDetails(details);

        return new ResponseEntity<>(errorDTO,HttpStatus.BAD_REQUEST);

    }

    @ExceptionHandler(value
            = InvalidConfigException.class)
    protected ResponseEntity<Object> handleConflict(
            RuntimeException ex, WebRequest request) {
        logger.error("Invalid Request");
        // @TODO Add this error to metrics monitoring

        String message = ex.getCause() == null ? ex.getMessage() :
                String.format("%s (%s)",  ex.getMessage(),ex.getCause().getLocalizedMessage());
        ErrorDTO errorDTO = new ErrorDTO();
        errorDTO.setTimestamp(new Date());
        errorDTO.setMessage(message);
        return new ResponseEntity<>(errorDTO,HttpStatus.BAD_REQUEST);

    }

}