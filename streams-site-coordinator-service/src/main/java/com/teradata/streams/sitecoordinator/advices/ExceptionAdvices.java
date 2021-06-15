package com.teradata.streams.sitecoordinator.advices;

import com.teradata.streams.api.common.external.ErrorDto;
import com.teradata.streams.sitecoordinator.exceptions.*;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.security.access.AccessDeniedException;
import org.springframework.security.authentication.BadCredentialsException;
import org.springframework.security.authentication.InsufficientAuthenticationException;
import org.springframework.security.core.AuthenticationException;
import org.springframework.validation.ObjectError;
import org.springframework.web.bind.MethodArgumentNotValidException;
import org.springframework.web.bind.annotation.ControllerAdvice;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.context.request.WebRequest;

import java.sql.SQLException;
import java.util.List;
import java.util.stream.Collectors;

@ControllerAdvice
public class ExceptionAdvices {
	
	private static final Logger logger = LoggerFactory.getLogger(ExceptionAdvices.class);

    @ExceptionHandler(InvalidRequestException.class)
    public ResponseEntity<ErrorDto> handleValidationExceptions(InvalidRequestException ex) {
        logger.warn("handleValidationExceptions() - reason: {}",ex.getMessage());
        logger.debug("controller exception",ex);
        ErrorDto errorDto = new ErrorDto();
        errorDto.setMessage(ex.getMessage());
        return ResponseEntity.status(HttpStatus.BAD_REQUEST).body(errorDto);
    }

    @ResponseStatus(HttpStatus.INTERNAL_SERVER_ERROR)
    @ExceptionHandler(Exception.class)
    public ResponseEntity<ErrorDto> handleExceptions(Exception ex) {
        logger.warn("handleExceptions() - reason: {}",ex.getMessage());
        logger.debug("controller exception",ex);
        ErrorDto errorDto = new ErrorDto();
        errorDto.setMessage(ex.getMessage());
        return new ResponseEntity<>(errorDto, HttpStatus.INTERNAL_SERVER_ERROR);
    }

    /**
     * Error Handler for Validation failures
     */
    @ExceptionHandler(value = {MethodArgumentNotValidException.class})
    protected ResponseEntity<Object> handleMethodArgumentNotValid(MethodArgumentNotValidException ex) {
        logger.warn("handleMethodArgumentNotValid() - reason: {}",ex.getMessage());
        logger.debug("controller exception",ex);
        // @TODO Add this error to metrics monitoring
        ErrorDto errorDto = new ErrorDto();
        StringBuilder errorMessageString = new StringBuilder();
        errorMessageString.append("Schema Validation Error -")
                .append(ex.getMessage()).append("; ");
        List<String> details = ex.getAllErrors()
                .stream()
                .map(ObjectError::getDefaultMessage)
                .collect(Collectors.toList());
        errorMessageString.append(String.join(";",details));
        errorDto.setMessage(errorMessageString.toString());
        return new ResponseEntity<>(errorDto, HttpStatus.BAD_REQUEST);

    }

    @ExceptionHandler(value
            = {SQLException.class, RuntimeException.class,
            AssertionError.class, InterruptedException.class, Throwable.class})
    protected ResponseEntity<Object> handleRequestProcessingException(
            Throwable ex, WebRequest request) {
        logger.warn("handleRequestProcessingException() - reason: {}",ex.getMessage());
        logger.debug("controller exception",ex);
        // @TODO Add this error to metrics monitoring
        ErrorDto errorDto = new ErrorDto();
        errorDto.setMessage(ex.getMessage());
        return new ResponseEntity<>(errorDto, HttpStatus.BAD_REQUEST);
    }


    @ExceptionHandler(value
            = {InvalidConfigException.class, CapacityException.class, IngestExecutionException.class,
            InvalidWorkerStateException.class, InvalidStreamStateException.class})
    protected ResponseEntity<Object> handleApplicationErrors(
            Throwable ex, WebRequest request) {
        logger.warn("handleApplicationErrors() - reason: {}",ex.getMessage());
        logger.debug("controller exception",ex);

        // @TODO Add this error to metrics monitoring
        ErrorDto errorDto = new ErrorDto();
        StringBuilder errorMessageString = new StringBuilder();
        errorMessageString.append(ex.getClass().getSimpleName()).append(" - ")
                .append(ex.getMessage()).append("; ");
        if(ex.getStackTrace()!=null){
            StackTraceElement stackTraceElement = ex.getStackTrace()[0];
            errorMessageString.append(String.format("Code location: %s -> %s() [ line - %s ]",
                    stackTraceElement.getClassName(),stackTraceElement.getMethodName(),stackTraceElement.getLineNumber()));
        }
        errorDto.setMessage(errorMessageString.toString());
        return new ResponseEntity<>(errorDto, HttpStatus.BAD_REQUEST);
    }

    /**
     * Exception Handler for Security
     */
    @ExceptionHandler({InsufficientAuthenticationException.class, BadCredentialsException.class,
            AuthenticationException.class })
    @ResponseStatus(HttpStatus.UNAUTHORIZED)
    public ResponseEntity<ErrorDto> handleAuthenticationException(
            Throwable ex) {
        logger.warn("handleAuthenticationException() - reason: {}",ex.getMessage());
        logger.debug("security filter exception",ex);

        String errorMessage = "Access denied for the given credentials";
        logger.error(errorMessage, ex);
        ErrorDto errorResponseDTO = new ErrorDto();
        errorResponseDTO.setMessage(errorMessage);

        return new ResponseEntity<>(errorResponseDTO, HttpStatus.UNAUTHORIZED);
    }

    @ExceptionHandler(AccessDeniedException.class)
    @ResponseStatus(HttpStatus.FORBIDDEN)
    public ResponseEntity<ErrorDto> handleAccessDeniedException(AccessDeniedException ex) {
        logger.warn("handleAccessDeniedException() - reason: {}",ex.getMessage());
        logger.debug("security filter exception",ex);

        ErrorDto errorResponseDTO = new ErrorDto();
        errorResponseDTO.setMessage(ex.getMessage());

        return new ResponseEntity<>(errorResponseDTO, HttpStatus.UNAUTHORIZED);
    }
}
