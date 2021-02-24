package com.teradata.streams.sitecoordinator.services;

import com.teradata.streams.sitecoordinator.dto.stream.ColumnMetadataDTO;
import com.teradata.streams.sitecoordinator.dto.stream.StartStreamRequestDTO;
import com.teradata.streams.sitecoordinator.exceptions.InvalidConfigException;
import com.teradata.streams.sitecoordinator.models.StreamModel;

import java.util.List;

public interface StreamService {
    public void validateConfiguration(StartStreamRequestDTO startStreamRequestDTO) throws InvalidConfigException;
    public void startStream(StartStreamRequestDTO streamModel) ;
    public void stopStream(String streamUID) ;
    public List<ColumnMetadataDTO> getColumnMetadata(String streamUID);
}
