package com.teradata.streams.sitecoordinator.models;

import com.teradata.streams.sitecoordinator.dto.stream.SystemType;

import java.util.Map;

public class SystemConfigModel {
    private Map<String,String> config;
    private SystemType systemType;
    private String secretsLookupKey;

    public SystemConfigModel(Map<String, String> config, SystemType systemType, String secretsLookupKey) {
        this.config = config;
        this.systemType = systemType;
        this.secretsLookupKey = secretsLookupKey;
    }

    public Map<String, String> getConfig() {
        return config;
    }

    public SystemType getSystemType() {
        return systemType;
    }

    public String getSecretsLookupKey() {
        return secretsLookupKey;
    }
}
