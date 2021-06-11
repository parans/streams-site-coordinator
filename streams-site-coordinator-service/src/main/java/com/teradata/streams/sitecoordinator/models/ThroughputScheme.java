package com.teradata.streams.sitecoordinator.models;

/**
 * Default implementation of the Provisioner service.
 *
 * @author sp186129
 */
public interface ThroughputScheme {
    int numberOfWorkers(int partitionCount);
}
