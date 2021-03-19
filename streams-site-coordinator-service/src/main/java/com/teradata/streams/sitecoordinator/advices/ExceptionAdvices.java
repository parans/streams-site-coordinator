package com.teradata.streams.sitecoordinator.advices;

import com.teradata.streams.api.client.exceptions.InvalidInputException;
import com.teradata.streams.api.common.external.ErrorDto;
import com.teradata.streams.sitecoordinator.exceptions.InvalidRequestException;
import lombok.extern.slf4j.Slf4j;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.ControllerAdvice;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.ResponseStatus;

@ControllerAdvice
@Slf4j
public class ExceptionAdvices {

    @ExceptionHandler(InvalidRequestException.class)
    public ResponseEntity<ErrorDto> handleValidationExceptions(InvalidRequestException ex) {

        ErrorDto errorDto = new ErrorDto();
        errorDto.setMessage(ex.getMessage());
        String errorMessage = "Request has validation errors.";
        logger.error(errorMessage, ex);
        return ResponseEntity.status(HttpStatus.BAD_REQUEST).body(errorDto);
    }

    @ResponseStatus(HttpStatus.INTERNAL_SERVER_ERROR)
    @ExceptionHandler(Exception.class)
    public ResponseEntity<ErrorDto> handleExceptions(Exception ex) {
        String errorMessage = "Error occurred while processing request";
        logger.error(errorMessage, ex);
        ErrorDto errorDto = new ErrorDto();
        errorDto.setMessage(errorMessage);
        return new ResponseEntity<>(errorDto, HttpStatus.INTERNAL_SERVER_ERROR);
    }
}
