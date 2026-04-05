package com.vcore.datawriter;

import com.azure.storage.blob.BlobContainerClient;
import com.azure.storage.blob.BlobServiceClient;
import com.azure.storage.blob.BlobServiceClientBuilder;
import com.azure.storage.blob.models.BlobItem;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoDatabase;
import org.bson.Document;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.*;
import com.azure.storage.blob.BlobClient;


/**
 * Utility to ingest files named "csv_*" in parallel using KBankCSVDataWriterHelper.
 */

public class CSVDataPointWriter {
    private int numTotalThreadsOrTasksForIngestion;
    private String blobConnectionString;
    private MongoCollection<Document> collection;
    private int batchSize;
    private BlobServiceClient blobServiceClient;
    private BlobContainerClient blobContainerClient;
    private String containerName;
    
    public CSVDataPointWriter(
        int numTotalThreadsOrTasksForIngestion,
        String blobConnectionString, 
        String mongoConnectionString, 
        int batchSize, 
        String containerName) throws IOException {

        if (mongoConnectionString == null || mongoConnectionString.isBlank()) {
            throw new IllegalArgumentException("mongoConnectionString must not be null/empty");
        }

        this.numTotalThreadsOrTasksForIngestion = numTotalThreadsOrTasksForIngestion;
        this.blobConnectionString = blobConnectionString;        
        this.batchSize = batchSize;
        this.containerName = containerName;

        this.blobServiceClient = new BlobServiceClientBuilder()
            .connectionString(this.blobConnectionString)
            .buildClient();
        this.blobContainerClient = blobServiceClient.getBlobContainerClient(this.containerName);

        if (!this.blobContainerClient.exists()) {
            throw new IOException("Azure container does not exist: " + this.containerName);
        }

        MongoClient mongoClient = MongoClients.create(mongoConnectionString);
		MongoDatabase sampleDb = mongoClient.getDatabase("sampleDb");
		
        this.collection = sampleDb.getCollection("sampleCollection");
        
        if(this.collection == null) {
            sampleDb.createCollection("sampleCollection");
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
                if(result.size() == this.numTotalThreadsOrTasksForIngestion) {
                    break; // limit to the configured number of threads/tasks for ingestion
                }   
            }
        }
        return result;
    }

    /**
     * Read CSV blob files named "csv_*" from the configured container and ingest each into the provided MongoCollection.
     * Each thread reads one blob file and spawns writer threads to perform point writes to the database.
     *
     * @param threadPoolSize size of the thread pool for reading blobs and writing documents
     * @throws IOException          if blob listing or container access fails
     * @throws InterruptedException if the calling thread is interrupted while waiting for tasks to complete
     */
    public void readBlobsAndIngestTovCore(int threadPoolSize) throws IOException, InterruptedException {
        if (threadPoolSize <= 0) throw new IllegalArgumentException("threadPoolSize must be > 0");

        // Get all the CSV files that were previously generated in the DataGenerator phase
        List<String> blobs = getCSVBlobFileNames();
        if (blobs.isEmpty()) return;

        System.out.println(
            "Found " + blobs.size() + 
            " CSV blobs to ingest. Starting point write ingestions using " + 
            threadPoolSize + " threads.");
        
        long startTimeInMillis = System.currentTimeMillis();
        
        // Create thread pool for blob readers (each will spawn writer threads)
        ExecutorService readerPool = Executors.newFixedThreadPool(threadPoolSize);
        
        try {
            List<Future<?>> readerFutures = new ArrayList<>();
            
            // Submit a reader task for each blob file
            for (String blobName : blobs) {
                Future<?> future = readerPool.submit(() -> {
                    try {
                        readBlobAndWriteToDatabase(blobName, threadPoolSize);
                    } catch (Exception e) {
                        System.err.println("Error processing blob " + blobName + ": " + e.getMessage());
                        e.printStackTrace();
                    }
                });
                readerFutures.add(future);
            }
            
            // Wait for all reader threads to finish
            readerPool.shutdown();
            boolean finished = readerPool.awaitTermination(60, TimeUnit.MINUTES);
            if (!finished) {
                readerPool.shutdownNow();
                throw new IOException("Timeout waiting for blob processing to complete");
            }
            
            // Check for exceptions
            for (Future<?> f : readerFutures) {
                try {
                    f.get();
                } catch (ExecutionException ee) {
                    throw new IOException("One of the blob processing tasks failed", ee.getCause());
                }
            }
            
        } finally {
            if (!readerPool.isTerminated()) {
                readerPool.shutdownNow();
            }
        }

        long endTimeInMillis = System.currentTimeMillis();
        System.out.println(
            "\nCompleted point write ingestion of " + 
            blobs.size() + 
            " CSV blobs in " + 
            (endTimeInMillis - startTimeInMillis) + 
            " ms. Approximate docs ingested = " 
            + (blobs.size() * this.batchSize));
    }
    
    /**
     * Read a single blob file and spawn writer threads to perform point writes to the database.
     * 
     * @param blobFileName name of the blob to read and write
     * @param writerThreadCount number of writer threads to spawn for this blob
     * @throws IOException if blob reading fails
     * @throws InterruptedException if interrupted while processing
     */
    private void readBlobAndWriteToDatabase(String blobFileName, int writerThreadCount) 
            throws IOException, InterruptedException {
        
        BlobClient blobClient = this.blobContainerClient.getBlobClient(blobFileName);
        if (!blobClient.exists()) {
            throw new IOException(
                "Azure blob not found: " + 
                blobFileName + 
                " in container " + 
                this.containerName);
        }

        // Parse all documents from the blob file
        List<Document> documents = new ArrayList<>();
        
        try (InputStream is = blobClient.openInputStream();
             BufferedReader r = new BufferedReader(new InputStreamReader(is, StandardCharsets.UTF_8))) {
            
            String line;
            while ((line = r.readLine()) != null) {
                line = line.trim();
                if (line.isEmpty()) continue;
                
                try {
                    documents.add(Document.parse(line));
                } catch (Exception ex) {
                    System.err.println("Error parsing line in " + blobFileName + ": " + ex.getMessage());
                    continue;
                }
            }
        }
        
        // Create thread pool for writers
        ExecutorService writerPool = Executors.newFixedThreadPool(writerThreadCount);
        
        try {
            // Distribute documents across writer threads
            int docsPerThread = (int) Math.ceil((double) documents.size() / writerThreadCount);
            List<Future<?>> writerFutures = new ArrayList<>();
            
            for (int i = 0; i < writerThreadCount; i++) {
                int startIdx = i * docsPerThread;
                int endIdx = Math.min(startIdx + docsPerThread, documents.size());
                
                if (startIdx >= documents.size()) break;
                
                List<Document> threadDocs = documents.subList(startIdx, endIdx);
                
                Future<?> future = writerPool.submit(() -> {
                    for (Document doc : threadDocs) {
                        try {
                            collection.insertOne(doc);
                        } catch (Exception ex) {
                            System.err.println("Insert failed: " + ex.getMessage());
                        }
                    }
                });
                
                writerFutures.add(future);
            }
            
            // Wait for all writer threads to finish
            writerPool.shutdown();
            boolean finished = writerPool.awaitTermination(30, TimeUnit.MINUTES);
            if (!finished) {
                writerPool.shutdownNow();
                throw new IOException("Timeout waiting for writer threads to complete for " + blobFileName);
            }
            
            // Check for exceptions
            for (Future<?> f : writerFutures) {
                try {
                    f.get();
                } catch (ExecutionException ee) {
                    throw new IOException("Writer thread failed for " + blobFileName, ee.getCause());
                }
            }
            
        } finally {
            if (!writerPool.isTerminated()) {
                writerPool.shutdownNow();
            }
        }
    }
}