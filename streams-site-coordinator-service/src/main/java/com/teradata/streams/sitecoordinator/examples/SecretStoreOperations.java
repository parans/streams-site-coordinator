package com.teradata.streams.sitecoordinator.examples;

import java.util.List;

import com.amazonaws.services.secretsmanager.AWSSecretsManager;
import com.amazonaws.services.secretsmanager.model.CreateSecretRequest;
import com.amazonaws.services.secretsmanager.model.CreateSecretResult;
import com.amazonaws.services.secretsmanager.model.DeleteSecretRequest;
import com.amazonaws.services.secretsmanager.model.ListSecretsRequest;
import com.amazonaws.services.secretsmanager.model.ListSecretsResult;
import com.amazonaws.services.secretsmanager.model.SecretListEntry;
import com.amazonaws.services.secretsmanager.model.UpdateSecretRequest;

/**
 * Examples of some of the operations we might want to do using the Amazon Secret store SDK
 */
public class SecretStoreOperations {
	private AWSSecretsManager secretsManager;
	
	public String createSecret(String secretName, String secretValue) {
		CreateSecretRequest request = new CreateSecretRequest().withName(secretName).withSecretString(secretValue);
		CreateSecretResult result = secretsManager.createSecret(request);
		return result.getARN();
	}

	public List<SecretListEntry> getSecrets() {
		ListSecretsRequest request = new ListSecretsRequest().withMaxResults(100);
		ListSecretsResult result = secretsManager.listSecrets(request);
		return result.getSecretList();
	}

	public void updateSecret(String secretId, String secretValue) {
		UpdateSecretRequest request = new UpdateSecretRequest().withSecretId(secretId).withSecretString(secretValue);
		secretsManager.updateSecret(request);
	}

	public void deleteSecrets(String secretId) {
		DeleteSecretRequest request = new DeleteSecretRequest().withSecretId(secretId);
		secretsManager.deleteSecret(request);
	}
}
