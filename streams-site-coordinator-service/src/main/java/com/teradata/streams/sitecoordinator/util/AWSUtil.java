package com.teradata.streams.sitecoordinator.util;

import com.amazonaws.auth.AWSCredentialsProvider;
import com.amazonaws.auth.AWSStaticCredentialsProvider;
import com.amazonaws.auth.BasicSessionCredentials;
import com.amazonaws.services.securitytoken.AWSSecurityTokenService;
import com.amazonaws.services.securitytoken.AWSSecurityTokenServiceAsyncClientBuilder;
import com.amazonaws.services.securitytoken.model.AWSSecurityTokenServiceException;
import com.amazonaws.services.securitytoken.model.AssumeRoleRequest;
import com.amazonaws.services.securitytoken.model.AssumeRoleResult;
import com.amazonaws.services.securitytoken.model.Credentials;
import com.teradata.streams.sitecoordinator.exceptions.AWSAssumeRoleException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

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
}
