package com.teradata.streams.sitecoordinator.examples;

import com.amazonaws.services.s3.AmazonS3;

/**
 * Examples of some of the operations we might want to do using the Amazon S3 SDK (e.g. for the dead-letter queue)
 */
public class S3Examples {
    private AmazonS3 storage;

    public void writeFile(String deadLetterBucket, String path, String fileContents) {
        storage.putObject(deadLetterBucket, path, fileContents);
    }
}
