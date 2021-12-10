package com.teradata.streams.sitecoordinator.exceptions;

import com.teradata.streams.sitecoordinator.dto.stream.StreamStatusDTO;

import javax.validation.constraints.NotNull;

/**
 * This exception is thrown when SC receives two or more concurrent requests to perform an action on the same stream
 * resource. StreamStatusDTO object can be used to set the current status(STARTING/STOPPING) of the stream, which forms
 * the body of the response that is sent back to the client.
 */
public class DuplicateStreamActionRequestException extends RuntimeException {
    private final StreamStatusDTO streamStatusDTO;

    public DuplicateStreamActionRequestException(@NotNull String message, StreamStatusDTO streamStatusDTO) {
        super(message);
        this.streamStatusDTO = streamStatusDTO;
    }

    public StreamStatusDTO getStreamStatusDTO() {
        return streamStatusDTO;
    }
}
