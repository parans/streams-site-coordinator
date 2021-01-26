package com.teradata.streams.sitecoordinator.examples;

import java.util.List;

import com.amazonaws.services.ecs.AmazonECS;
import com.amazonaws.services.ecs.model.ContainerDefinition;
import com.amazonaws.services.ecs.model.KeyValuePair;
import com.amazonaws.services.ecs.model.RegisterTaskDefinitionRequest;
import com.amazonaws.services.ecs.model.RegisterTaskDefinitionResult;
import com.amazonaws.services.ecs.model.StartTaskRequest;
import com.amazonaws.services.ecs.model.StartTaskResult;
import com.amazonaws.services.ecs.model.StopTaskRequest;
import com.amazonaws.services.ecs.model.Task;
import com.amazonaws.services.ecs.model.TaskDefinition;

/**
 * Examples of some of the operations we might want to do using the ECS SDK to start and stop workers.
 */
public class TaskManagementExamples {
	private AmazonECS ecsClient;
	
	public void startStreamIngestWorker() {
		// some examples of registering a task definition for a container with environment variables and/or command line arguments
		KeyValuePair env = new KeyValuePair().withName("hello").withValue("world");
		ContainerDefinition containers = new ContainerDefinition().withEnvironment(env)
																  .withImage("ingest-worker")
																  .withCommand("-command -line -arguments")
																  .withCpu(2);
		RegisterTaskDefinitionRequest task = new RegisterTaskDefinitionRequest().withContainerDefinitions(containers)
				                                                                .withMemory("512mb")
				                                                                .withTaskRoleArn("myrole");
		RegisterTaskDefinitionResult taskDefinitionResut = ecsClient.registerTaskDefinition(task);
		TaskDefinition taskDefinition = taskDefinitionResut.getTaskDefinition();
		StartTaskRequest startTaskRequest = new StartTaskRequest().withCluster("ingest-cluster")
															      .withTaskDefinition(taskDefinition.getTaskDefinitionArn())
															      .withStartedBy("info about the site coordinator maybe");
																					
		StartTaskResult result = ecsClient.startTask(startTaskRequest);
		List<Task> tasks = result.getTasks();
		// TODO: check result, get status, health, etc.
	}

	public void stopStreamIngestWorker(String clusterId, String taskId) {
		// TODO stop might try to send some signal to the worker to stop gracefully first.  
		// TODO: What does stopTask actually do?  If it sends SIGINT, maybe we can capture that to shut down gracefully
		StopTaskRequest stopTaskRequest = new StopTaskRequest().withCluster(clusterId)
															   .withTask(taskId)
															   .withReason("describe why it was stopped");
		ecsClient.stopTask(stopTaskRequest);
		// TODO: check result
	}
}
