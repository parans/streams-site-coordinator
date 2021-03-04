package com.teradata.streams.sitecoordinator.models;

import com.teradata.streams.sitecoordinator.dto.stream.StartStreamRequestDTO;

import java.util.Map;

public class SystemConfigModel {
    private Map<String,String> config;
    private StartStreamRequestDTO.SystemType systemType;
    private String secretsLookupKey;

    public SystemConfigModel(Map<String, String> config, StartStreamRequestDTO.SystemType systemType, String secretsLookupKey) {
        this.config = config;
        this.systemType = systemType;
        this.secretsLookupKey = secretsLookupKey;
    }

    public Map<String, String> getConfig() {
        return config;
    }

    public StartStreamRequestDTO.SystemType getSystemType() {
        return systemType;
    }

    public String getSecretsLookupKey() {
        return secretsLookupKey;
    }
}
