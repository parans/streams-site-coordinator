package com.teradata.streams.sitecoordinator.util;

import com.teradata.streams.sitecoordinator.exceptions.SecretNotFoundException;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.google.api.gax.core.FixedCredentialsProvider;
import com.google.api.gax.rpc.ApiException;
import com.google.auth.Credentials;
import com.google.cloud.secretmanager.v1.*;
import com.google.auth.oauth2.GoogleCredentials;
import java.io.IOException;
import java.io.InputStream;

public class GCPUtil {
    private static final Logger logger = LoggerFactory.getLogger(GCPUtil.class);

    private GCPUtil() {}

    public static String getSecret(String projectId, String secretId) {
        try {
            // todo: replace key.json file with WORKLOAD_IDENTITY implementation. 
            // Once you have retreived your key.json file from the Google Cloud Service Accounts
            // Add the key.json file to the src/main/resources folder for the below to function.
            InputStream in = GCPUtil.class.getResourceAsStream("/key.json");

            Credentials serviceCredentials = GoogleCredentials.fromStream(in);

            SecretManagerServiceSettings serviceSettings =
                    SecretManagerServiceSettings.newBuilder()
                            .setCredentialsProvider(FixedCredentialsProvider.create(serviceCredentials))
                            .build();

            try (SecretManagerServiceClient secretManagerServiceClient = SecretManagerServiceClient.create(serviceSettings)) {
                
                // versioning hardcoded to latest for parity with AWS functionality.
                SecretVersionName secretVersionName = SecretVersionName.of(projectId, secretId, "latest");
                AccessSecretVersionResponse secret = secretManagerServiceClient.accessSecretVersion(secretVersionName);

                return secret.getPayload().getData().toStringUtf8();
            } finally {
                in.close();
            }
        } catch (SecretNotFoundException e) {
            logger.error("The requested ingest worker tag was not found", e);
            throw new SecretNotFoundException(e.getMessage());
        }  catch (ApiException | IOException e) {
            String message = "Secret manager get request was invalid due to: " + e.getMessage();
            logger.error(message);
            throw new SecretNotFoundException(message);
        }
    }
    
}
