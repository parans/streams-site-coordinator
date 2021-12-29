package com.teradata.streams.sitecoordinator.util;

import com.amazonaws.auth.AWSCredentialsProvider;
import com.amazonaws.auth.AWSStaticCredentialsProvider;
import com.amazonaws.auth.BasicSessionCredentials;
import com.amazonaws.services.ecs.AmazonECS;
import com.amazonaws.services.ecs.AmazonECSClientBuilder;
import com.amazonaws.services.ecs.model.Cluster;
import com.amazonaws.services.ecs.model.DescribeClustersRequest;
import com.amazonaws.services.ecs.model.DescribeClustersResult;
import com.amazonaws.services.secretsmanager.AWSSecretsManager;
import com.amazonaws.services.secretsmanager.AWSSecretsManagerClientBuilder;
import com.amazonaws.services.secretsmanager.model.GetSecretValueRequest;
import com.amazonaws.services.secretsmanager.model.ResourceNotFoundException;
import com.amazonaws.services.securitytoken.AWSSecurityTokenService;
import com.amazonaws.services.securitytoken.AWSSecurityTokenServiceAsyncClientBuilder;
import com.amazonaws.services.securitytoken.model.AWSSecurityTokenServiceException;
import com.amazonaws.services.securitytoken.model.AssumeRoleRequest;
import com.amazonaws.services.securitytoken.model.AssumeRoleResult;
import com.amazonaws.services.securitytoken.model.Credentials;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.teradata.streams.sitecoordinator.exceptions.AWSAssumeRoleException;
import com.teradata.streams.sitecoordinator.exceptions.MalformedSecretException;
import com.teradata.streams.sitecoordinator.exceptions.SecretNotFoundException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.List;

public class AWSUtil {
    private static final Logger logger = LoggerFactory.getLogger(AWSUtil.class);

    public static final String ROLE_SESSION_NAME = "VANTAGE_STREAMS";

    private AWSUtil() {
    }

    public static AWSCredentialsProvider assumeRoleAndGetTemporarySessionCredentials(
            String roleArn, String externalId, String region) {

        AWSSecurityTokenService stsClient = AWSSecurityTokenServiceAsyncClientBuilder
                .standard()
                .withRegion(region)
                .build();

        AssumeRoleRequest assumeRoleRequest = new AssumeRoleRequest()
                .withRoleArn(roleArn)
                .withRoleSessionName(ROLE_SESSION_NAME)
                .withExternalId(externalId);

        try {
            AssumeRoleResult roleResponse = stsClient.assumeRole(assumeRoleRequest);
            Credentials sessionCredentials = roleResponse.getCredentials();

            return new AWSStaticCredentialsProvider(
                    new BasicSessionCredentials(sessionCredentials.getAccessKeyId(),
                            sessionCredentials.getSecretAccessKey(),
                            sessionCredentials.getSessionToken()));

        } catch (AWSSecurityTokenServiceException ex) {
            logger.error("An error occurred while assuming role. Request details may be invalid.", ex);

            throw new AWSAssumeRoleException(ex.getErrorMessage());
        }
    }

    public static JsonNode getPropertiesFromSecretsManager(String region , String secretKey) {

        JsonNode secretStringJson = null;

        AWSSecretsManager client = AWSSecretsManagerClientBuilder.standard()
                .withRegion(region)
                .build();

        GetSecretValueRequest getSecretValueRequest = new GetSecretValueRequest()
                .withSecretId(secretKey);

        try {
            ObjectMapper mapper = new ObjectMapper();
            secretStringJson = mapper.readTree(client.getSecretValue(getSecretValueRequest).getSecretString());
        } catch (JsonProcessingException e) {
            logger.error("Failed to get properties from secret manager", e);

            throw new MalformedSecretException(e.getMessage());
        } catch (ResourceNotFoundException e) {
            logger.error("The requested secret "+ secretKey + " was not found", e);

            throw new SecretNotFoundException(e.getMessage());
        }


        return secretStringJson;
    }

    public static String getCapacityProviderName(String ecsCluster)  {
        AmazonECS amazonECS = AmazonECSClientBuilder.standard().build();
        DescribeClustersRequest describeClustersRequest = new DescribeClustersRequest().withClusters(ecsCluster);
        DescribeClustersResult describeClustersResult = amazonECS.describeClusters(describeClustersRequest);
        List<Cluster> clustersList = describeClustersResult.getClusters();
        if(clustersList.size() == 0){
            String errorMessage = String.format("Cluster {} not found.", ecsCluster);
            logger.error(errorMessage);
            throw new ResourceNotFoundException(errorMessage);
        }
        Cluster mainCluster = clustersList.get(0);
        List<String> capacityProviderList = mainCluster.getCapacityProviders();
        if(capacityProviderList.size() == 0){
            String errorMessage = String.format("No capacity provider found in cluster {}.", ecsCluster);
            logger.error(errorMessage);
            throw new ResourceNotFoundException(errorMessage);
        }
        return capacityProviderList.get(0);
    }

}
