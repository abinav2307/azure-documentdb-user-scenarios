package com.vcore.datagenerator;

import com.azure.core.annotation.Get;
import com.azure.storage.blob.*;
import com.azure.storage.blob.models.BlobItem;
import com.azure.storage.blob.specialized.AppendBlobClient;

import java.io.*;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

/**
 * Utility to consolidate all CSV blobs from multiple containers into a single blob called "csvfilesconsolidated.csv"
 * in the "containerconsolidated" container. Appends after each blob is read to avoid memory issues.
 * This version reads the entire blob file and appends it as a block.
 */
public class CSVFileConsolidator {

    private final String blobConnectionString;
    private BlobServiceClient blobServiceClient;
    private final String sourceContainerName;
    private final String consolidatedContainerName = "containerconsolidatedv2";
    private final String consolidatedBlobName = "csvfilesconsolidated.csv";
    private final int threadPoolSize;

    public CSVFileConsolidator(String blobConnectionString, String sourceContainerName, int threadPoolSize) {
        this.blobConnectionString = blobConnectionString;
        this.sourceContainerName = sourceContainerName;
        this.threadPoolSize = threadPoolSize;
    }

    /**
     * Reads all blobs in each container whose names start with "csv_" and appends their contents
     * to a blob named "csvfilesconsolidated.csv" in the "containerconsolidated" container.
     * Reads the entire blob file and appends it as a block.
     */
    public void consolidateCSVBlobsFromContainers() throws IOException {
        // Get container clients
        this.blobServiceClient = new BlobServiceClientBuilder()
            .connectionString(this.blobConnectionString)
            .buildClient();

        BlobContainerClient sourceContainer = blobServiceClient.getBlobContainerClient(this.sourceContainerName);
        BlobContainerClient targetContainer = blobServiceClient.getBlobContainerClient(this.consolidatedContainerName);
        
        // Ensure target container exists
        if (!targetContainer.exists()) {
            targetContainer.create();
            System.out.println("Created target container: " + this.consolidatedContainerName);
        }
        
        // Get append blob client for the consolidated file
        AppendBlobClient consolidatedBlob = targetContainer
            .getBlobClient(this.consolidatedBlobName)
            .getAppendBlobClient();
        
        // Create the append blob if it doesn't exist
        boolean isNewFile = !consolidatedBlob.exists();
        if (isNewFile) {
            consolidatedBlob.create();
        }
        
        ExecutorService es = Executors.newFixedThreadPool(this.threadPoolSize);
        
        // Iterate through all blobs in the source container
        for (BlobItem blobItem : sourceContainer.listBlobs()) {
            String blobName = blobItem.getName();
            
            CSVFileConsolidatorHelper helper = new CSVFileConsolidatorHelper(
                sourceContainer,
                consolidatedBlob,
                blobName);

            es.submit(helper);
        }
        es.shutdown();
        try {
			es.awaitTermination(1, TimeUnit.HOURS);
		} catch (InterruptedException e) {
			e.printStackTrace();
		}
    }
}