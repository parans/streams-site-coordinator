package com.teradata.streams.sitecoordinator.advices;

import com.teradata.streams.common.dto.ErrorDTO;
import com.teradata.streams.sitecoordinator.dto.stream.StreamStatusDTO;
import com.teradata.streams.sitecoordinator.exceptions.*;
import com.teradata.streams.sitecoordinator.exceptions.UnsupportedOperationException;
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
    public ResponseEntity<ErrorDTO> handleValidationExceptions(InvalidRequestException ex) {
        logger.warn("handleValidationExceptions() - reason: {}", ex.getMessage());
        logger.trace("controller exception",ex);
        ErrorDTO errorDto = new ErrorDTO();
        errorDto.setMessage(ex.getMessage());
        return ResponseEntity.status(HttpStatus.BAD_REQUEST).body(errorDto);
    }

    // DuplicateStreamActionRequestException is raised when there are two concurrent stream action requests processed
    // on the same resource. This exception is handled gracefully by catching it here and returning 200 OK response
    // back to the client, making the operation idempotent.
    @ExceptionHandler(DuplicateStreamActionRequestException.class)
    public ResponseEntity<StreamStatusDTO> handleIdempotentRequests(DuplicateStreamActionRequestException ex) {
        logger.warn("handleIdempotentRequests() - reason: {}", ex.getMessage());
        logger.trace("controller exception", ex);

        return ResponseEntity.status(HttpStatus.OK).body(ex.getStreamStatusDTO());
    }

    @ExceptionHandler(ResourceNotFoundException.class)
    public ResponseEntity<ErrorDTO> handleResourceNotFoundException(ResourceNotFoundException ex) {
        logger.warn("handleResourceNotFoundException() - reason: {}",ex.getMessage());
        logger.trace("handleResourceNotFoundException ",ex);

        ErrorDTO errorDto = new ErrorDTO();
        errorDto.setMessage(ex.getMessage());
        return ResponseEntity.status(HttpStatus.NOT_FOUND).body(errorDto);
    }

    @ExceptionHandler(UnsupportedOperationException.class)
    public ResponseEntity<ErrorDTO> handleUnsupportedOperationException(UnsupportedOperationException ex) {
        logger.warn("handleUnsupportedOperationException() - reason: {}",ex.getMessage());
        logger.trace("Operation is not currently supported.",ex);

        ErrorDTO errorResponseDTO = new ErrorDTO();
        errorResponseDTO.setMessage(ex.getMessage());

        return new ResponseEntity<>(errorResponseDTO, HttpStatus.NOT_IMPLEMENTED);
    }

    @ExceptionHandler(InvalidKafkaConfigException.class)
    public ResponseEntity<ErrorDTO> handleInvalidKafkaConfigException(InvalidKafkaConfigException ex) {
        logger.warn("handleInvalidKafkaConfigException() - reason: {}",ex.getMessage());
        logger.trace("handleInvalidKafkaConfigException.", ex);

        ErrorDTO errorResponseDTO = new ErrorDTO();
        errorResponseDTO.setMessage(ex.getMessage());

        return new ResponseEntity<>(errorResponseDTO, HttpStatus.BAD_REQUEST);
    }

    @ResponseStatus(HttpStatus.INTERNAL_SERVER_ERROR)
    @ExceptionHandler(value = { ServiceException.class, Exception.class})
    public ResponseEntity<ErrorDTO> handleExceptions(Exception ex) {
        logger.warn("handleExceptions() - reason: {}", ex.getMessage());
        logger.trace("controller exception", ex);
        ErrorDTO errorDto = new ErrorDTO();
        errorDto.setMessage(ex.getMessage());
        return new ResponseEntity<>(errorDto, HttpStatus.INTERNAL_SERVER_ERROR);
    }

    /**
     * Error Handler for Validation failures
     */
    @ExceptionHandler(value = {MethodArgumentNotValidException.class})
    protected ResponseEntity<Object> handleMethodArgumentNotValid(MethodArgumentNotValidException ex) {
        logger.warn("handleMethodArgumentNotValid() - reason: {}",ex.getMessage());
        logger.trace("controller exception",ex);
        // @TODO Add this error to metrics monitoring
        ErrorDTO errorDto = new ErrorDTO();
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

    @ExceptionHandler(value = {SQLException.class, RuntimeException.class, AssertionError.class, InterruptedException.class, Throwable.class})
    protected ResponseEntity<Object> handleRequestProcessingException(Throwable ex, WebRequest request) {
        logger.warn("handleRequestProcessingException() - reason: {} ({})",ex.getMessage(), ex.toString());
        ex.printStackTrace();   // show the stack of where the problem occurred
        logger.trace("controller exception",ex);
        // @TODO Add this error to metrics monitoring
        ErrorDTO errorDto = new ErrorDTO();
        errorDto.setMessage(ex.getMessage());
        return new ResponseEntity<>(errorDto, HttpStatus.BAD_REQUEST);
    }

    @ExceptionHandler(value
            = {InvalidConfigException.class, CapacityException.class, IngestExecutionException.class,
            InvalidWorkerStateException.class, InvalidStreamStateException.class})
    protected ResponseEntity<Object> handleApplicationErrors(
            Throwable ex, WebRequest request) {
        logger.warn("handleApplicationErrors() - reason: {}",ex.getMessage());
        logger.trace("controller exception",ex);

        // @TODO Add this error to metrics monitoring
        ErrorDTO errorDto = new ErrorDTO();
        StringBuilder errorMessageString = new StringBuilder();
        errorMessageString.append(ex.getClass().getSimpleName()).append(" - ")
                .append(ex.getMessage());
        errorDto.setMessage(errorMessageString.toString());
        return new ResponseEntity<>(errorDto, HttpStatus.BAD_REQUEST);
    }

    @ExceptionHandler(BadCredentialsException.class)
    @ResponseStatus(HttpStatus.UNAUTHORIZED)
    public ResponseEntity<ErrorDTO> handleBadCredentialsException(
            Throwable ex) {
        logger.warn("handleBadCredentialsException() - reason: {}", ex.getMessage());
        logger.trace("security filter/Controller exception - ", ex);
        ErrorDTO errorResponseDTO = new ErrorDTO();
        errorResponseDTO.setMessage(ex.getMessage());

        return new ResponseEntity<>(errorResponseDTO, HttpStatus.UNAUTHORIZED);
    }

    /**
     * Exception Handler for Security
     */
    @ExceptionHandler({InsufficientAuthenticationException.class, AuthenticationException.class })
    @ResponseStatus(HttpStatus.UNAUTHORIZED)
    public ResponseEntity<ErrorDTO> handleAuthenticationException(
            Throwable ex) {
        logger.warn("handleAuthenticationException() - reason: {}",ex.getMessage());
        logger.trace("security filter exception",ex);

        String errorMessage = "Access denied for the given credentials";
        logger.trace(errorMessage, ex);
        ErrorDTO errorResponseDTO = new ErrorDTO();
        errorResponseDTO.setMessage(errorMessage);

        return new ResponseEntity<>(errorResponseDTO, HttpStatus.UNAUTHORIZED);
    }

    @ExceptionHandler(AccessDeniedException.class)
    @ResponseStatus(HttpStatus.FORBIDDEN)
    public ResponseEntity<ErrorDTO> handleAccessDeniedException(AccessDeniedException ex) {
        logger.warn("handleAccessDeniedException() - reason: {}",ex.getMessage());
        logger.trace("security filter exception",ex);

        ErrorDTO errorResponseDTO = new ErrorDTO();
        errorResponseDTO.setMessage(ex.getMessage());

        return new ResponseEntity<>(errorResponseDTO, HttpStatus.FORBIDDEN);
    }
}
