package com.vcore.datawriter;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import org.bson.Document;

import com.azure.storage.blob.BlobContainerClient;
import com.azure.storage.blob.BlobServiceClient;
import com.azure.storage.blob.BlobServiceClientBuilder;
import com.azure.storage.blob.models.BlobItem;
import com.azure.storage.blob.specialized.AppendBlobClient;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoDatabase;

public class CSVDataWriterFromChunks {

    private String blobConnectionString;
    private MongoCollection<Document> collection;
    private int numThreads;
    private BlobServiceClient blobServiceClient;
    private BlobContainerClient blobContainerClient;
    private AppendBlobClient appendBlobClient;
    private String containerName;
    private int distributorId;
    private int threadPoolSize;
    private int numMachines;
    
    public CSVDataWriterFromChunks(
        String blobConnectionString,
        String mongoConnectionString, 
        int numThreads, 
        int threadPoolSize,
        String containerName,
        int distributorId,
        int numMachines) throws IOException {

        this.blobConnectionString = blobConnectionString;

            this.distributorId = distributorId;
            this.threadPoolSize = threadPoolSize;
            this.numMachines = numMachines;

            if (mongoConnectionString == null || mongoConnectionString.isBlank()) {
                throw new IllegalArgumentException("mongoConnectionString must not be null/empty");
            }
            
            this.numThreads = Math.max(1, numThreads);
            this.containerName = containerName;

            String conn = System.getenv("AZURE_STORAGE_CONNECTION_STRING");
            if (conn == null || conn.isBlank()) conn = this.blobConnectionString;

            this.blobServiceClient = new BlobServiceClientBuilder()
                .connectionString(conn)
                .buildClient();

            this.blobContainerClient = blobServiceClient.getBlobContainerClient(this.containerName);

            if (!this.blobContainerClient.exists()) {
                throw new IOException("Azure container does not exist: " + this.containerName);
            }

            BlobContainerClient sourceContainer = blobServiceClient.getBlobContainerClient(containerName);
            
            String fileNameToProcess = getCSVBlobFileNames().get(0);

            // Get append blob client for the consolidated file
            this.appendBlobClient = sourceContainer
                .getBlobClient(fileNameToProcess)
                .getAppendBlobClient();
                
            MongoClient mongoClient = MongoClients.create(mongoConnectionString);
            MongoDatabase sampleKBankDb = mongoClient.getDatabase("sampleDb");
            this.collection = sampleKBankDb.getCollection("asosCollection");
            
            if(this.collection == null) {
                sampleKBankDb.createCollection("asosCollection");
            }
    }

    /**
     * List blob names in the configured container that start with "csv_".
     * Uses AZURE_STORAGE_CONNECTION_STRING env var first, then falls back to the embedded connection string.
     *
     * @return list of blob names that begin with "csv_"
     * @throws IOException if the connection string or container is not available or another I/O error occurs
     */
    public List<String> getCSVBlobFileNames() throws IOException {

        List<String> result = new ArrayList<>();

        for (BlobItem item : this.blobContainerClient.listBlobs()) {
            String name = item.getName();
            if (name != null && name.startsWith("csv")) {
                result.add(name);
            }
        }
        return result;
    }

    public void ingestDataFromFileInChunks() throws IOException {

        long blobSize = this.appendBlobClient.getProperties().getBlobSize();
        long chunkSize = blobSize / this.numThreads;

        int maxOffSetValue = this.numThreads; // 10,000
        
        /*List<Integer> minOffSetRanges = Arrays.asList(
            0, 
            maxOffSetValue/this.numMachines, 
            maxOffSetValue * 2/this.numMachines);

        List<Integer> maxOffSetRanges = Arrays.asList(
            maxOffSetValue/this.numMachines - 1, 
            maxOffSetValue * 2/this.numMachines - 1, 
            maxOffSetValue - 1); */
        
        List<Integer> minOffSetRanges = new ArrayList<>();
        List<Integer> maxOffSetRanges = new ArrayList<>();
        
        // [0, 2500, 5000, 7500]
        // [2499, 4999, 7499, 9999]
        for (int i = 0; i < this.numMachines; i++) {
            if (i == 0) {
                minOffSetRanges.add(0); 
                maxOffSetRanges.add((maxOffSetValue * (i + 1)/ this.numMachines) - 1);
            } else {
                minOffSetRanges.add((i * (maxOffSetValue / this.numMachines)));
                maxOffSetRanges.add(((i + 1) * (maxOffSetValue / this.numMachines)) - 1);
            }
        }

        int minOffSetRange = minOffSetRanges.get(this.distributorId);
        int maxOffSetRange = maxOffSetRanges.get(this.distributorId);   

        ExecutorService pool = Executors.newFixedThreadPool(this.threadPoolSize);

        long startTimeInMillis = System.currentTimeMillis();
        for (int eachTask = minOffSetRange; eachTask < maxOffSetRange; eachTask++) {
            long startOffset = eachTask * chunkSize;
            long endOffset = (eachTask == this.numThreads - 1) ? blobSize - 1 : (startOffset + chunkSize - 1);

            CSVDataWriterFromChunksHelper helper = new CSVDataWriterFromChunksHelper(
                startOffset, 
                endOffset, 
                eachTask,
                this.appendBlobClient,
                this.collection);

            pool.submit(helper);
        }

        pool.shutdown();
        try {
			pool.awaitTermination(1, TimeUnit.HOURS);
		} catch (InterruptedException e) {
			e.printStackTrace();
		}

        long endTimeInMillis = System.currentTimeMillis();
        System.out.println(
            "Completed parsing " + 
            (((maxOffSetRanges.get(this.distributorId)) - (minOffSetRanges.get(this.distributorId))) * 2000) + 
            " documents in: " +
            (endTimeInMillis - startTimeInMillis) + 
            " ms");
    }
}
