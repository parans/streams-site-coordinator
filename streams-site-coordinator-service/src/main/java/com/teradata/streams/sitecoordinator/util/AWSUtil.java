package com.teradata.streams.sitecoordinator.util;

import software.amazon.awssdk.auth.credentials.AwsCredentialsProvider;
import software.amazon.awssdk.auth.credentials.AwsSessionCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.ecs.EcsClient;
import software.amazon.awssdk.services.ecs.model.Cluster;
import software.amazon.awssdk.services.ecs.model.DescribeClustersRequest;
import software.amazon.awssdk.services.ecs.model.DescribeClustersResponse;
import software.amazon.awssdk.services.secretsmanager.SecretsManagerClient;
import software.amazon.awssdk.services.secretsmanager.model.GetSecretValueRequest;
import software.amazon.awssdk.services.secretsmanager.model.ResourceNotFoundException;
import software.amazon.awssdk.services.sts.StsClient;
import software.amazon.awssdk.services.sts.model.StsException;
import software.amazon.awssdk.services.sts.model.AssumeRoleRequest;
import software.amazon.awssdk.services.sts.model.AssumeRoleResponse;
import software.amazon.awssdk.services.sts.model.Credentials;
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

    public static AwsCredentialsProvider assumeRoleAndGetTemporarySessionCredentials(
            String roleArn, String externalId, String region) {

        StsClient stsClient = StsClient.builder()
                .region(Region.of(region))
                .build();

        try {
            AssumeRoleRequest assumeRoleRequest = AssumeRoleRequest.builder()
                    .roleArn(roleArn)
                    .roleSessionName(ROLE_SESSION_NAME)
                    .externalId(externalId)
                    .build();

            AssumeRoleResponse roleResponse = stsClient.assumeRole(assumeRoleRequest);
            Credentials sessionCredentials = roleResponse.credentials();

            return StaticCredentialsProvider.create(
                    AwsSessionCredentials.create(sessionCredentials.accessKeyId(),
                            sessionCredentials.secretAccessKey(),
                            sessionCredentials.sessionToken())
            );

        } catch (StsException ex) {
            logger.error("An error occurred while assuming role. Request details may be invalid.", ex);

            throw new AWSAssumeRoleException(ex.getMessage());
        }
    }

    public static JsonNode getPropertiesFromSecretsManager(String region , String secretKey) {

        JsonNode secretStringJson = null;

        SecretsManagerClient client = SecretsManagerClient.builder()
                .region(Region.of(region))
                .build();

        GetSecretValueRequest getSecretValueRequest = GetSecretValueRequest.builder()
                .secretId(secretKey).build();

        try {
            ObjectMapper mapper = new ObjectMapper();
            secretStringJson = mapper.readTree(client.getSecretValue(getSecretValueRequest).secretString());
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
        EcsClient amazonECS = EcsClient.builder().build();
        DescribeClustersRequest describeClustersRequest = DescribeClustersRequest.builder()
                                                            .clusters(ecsCluster)
                                                            .build();
        DescribeClustersResponse describeClustersResult = amazonECS.describeClusters(describeClustersRequest);
        List<Cluster> clustersList = describeClustersResult.clusters();
        if(clustersList.isEmpty()){
            String errorMessage = String.format("Cluster %s not found.", ecsCluster);
            logger.error(errorMessage);
            throw ResourceNotFoundException.builder().message(errorMessage).build();
        }
        Cluster mainCluster = clustersList.get(0);
        List<String> capacityProviderList = mainCluster.capacityProviders();
        if(capacityProviderList.isEmpty()){
            String errorMessage = String.format("No capacity provider found in cluster %s.", ecsCluster);
            logger.error(errorMessage);
            throw ResourceNotFoundException.builder().message(errorMessage).build();
        }
        return capacityProviderList.get(0);
    }

}
