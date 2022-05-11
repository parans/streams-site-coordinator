package com.teradata.streams.sitecoordinator.util;

import com.teradata.streams.sitecoordinator.exceptions.SecretNotFoundException;
import com.teradata.streams.sitecoordinator.exceptions.NullProjectIdException;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.google.api.gax.rpc.ApiException;
import com.google.cloud.secretmanager.v1.*;
import com.google.cloud.ServiceOptions;
import java.io.IOException;

public class GCPUtil {
    private static final Logger logger = LoggerFactory.getLogger(GCPUtil.class);

    private GCPUtil() {}

    public static String getSecret(String secretId) {

        try (SecretManagerServiceClient secretManagerServiceClient = SecretManagerServiceClient.create()) {               
                // versioning hardcoded to latest for parity with AWS functionality.
                String projectId = ServiceOptions.getDefaultProjectId();
                if (projectId == null || projectId.isBlank()) {
                    throw new NullProjectIdException("Project Id is not set.");
                }
                SecretVersionName secretVersionName = SecretVersionName.of(projectId, secretId, "latest");
                AccessSecretVersionResponse secret = secretManagerServiceClient.accessSecretVersion(secretVersionName);
                return secret.getPayload().getData().toStringUtf8();
        } catch (SecretNotFoundException e) {
            logger.error("The requested ingest worker tag was not found", e);
            throw new SecretNotFoundException(e.getMessage());
        } catch (ApiException | IOException e) {
            String message = "Secret manager get request was invalid due to: " + e.getMessage();
            logger.error(message);
            throw new SecretNotFoundException(message);
        } catch (NullProjectIdException e) {
            logger.error("Project Id is not set.");
            throw new NullProjectIdException(e.getMessage());
        }
    }
    
}
