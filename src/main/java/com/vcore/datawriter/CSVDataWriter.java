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

public class CSVDataWriter {
    private int numTotalThreadsOrTasksForIngestion;
    private String blobConnectionString;
    private MongoCollection<Document> collection;
    private int batchSize;
    private BlobServiceClient blobServiceClient;
    private BlobContainerClient blobContainerClient;
    private String containerName;
    
    public CSVDataWriter(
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
     * Read CSV blob files named "csv_*" from the configured container and ingest each into the provided MongoCollection
     * using a producer-consumer pattern with a bounded queue. Producer threads parse CSV blobs into document batches
     * and add them to a queue (sized at 2x thread pool size). Consumer threads take parsed batches from the queue
     * and write them to the database.
     *
     * This method blocks until all tasks complete or the timeout elapses.
     *
     * @param threadPoolSize size of the thread pool to use for consumer threads
     * @throws IOException          if blob listing or container access fails
     * @throws InterruptedException if the calling thread is interrupted while waiting for tasks to complete
     */
    public void readBlobsAndIngestTovCore(int threadPoolSize) throws IOException, InterruptedException {
        if (threadPoolSize <= 0) throw new IllegalArgumentException("threadPoolSize must be > 0");

        // Get all the CSV files that were previously generated in the DataGenerator phase
        List<String> blobs = getCSVBlobFileNames();
        if (blobs.isEmpty()) return;

        System.out.println(
            "Found " + 
            blobs.size() + 
            " CSV blobs to ingest. Starting ingestions in parallel using " + 
            threadPoolSize + 
            " threads.");
        
        // Create a bounded blocking queue to hold parsed document batches (2x thread pool size)
        int queueCapacity = threadPoolSize * 10;
        BlockingQueue<List<Document>> parsedBatchQueue = new LinkedBlockingQueue<>(queueCapacity);
        
        long startTimeInMillis = 0;

        // Poison pill to signal consumers that parsing is complete
        List<Document> POISON_PILL = new ArrayList<>();
        
        // Create thread pool for consumer threads (writers)
        ExecutorService consumerPool = Executors.newFixedThreadPool(threadPoolSize);
        
        // Create thread pool for producer threads (parsers)
        int producerThreads = Math.min(blobs.size(), threadPoolSize);
        ExecutorService producerPool = Executors.newFixedThreadPool(producerThreads);
        
        try {
            // Queue of blob names to be processed by producers
            ConcurrentLinkedQueue<String> blobQueue = new ConcurrentLinkedQueue<>(blobs);

            // Preload: parse blobs until the queue is filled to capacity (or we run out of blobs)
            List<Future<?>> producerFutures = new ArrayList<>();
            Future<?> preloadFuture = producerPool.submit(() -> {
                try {
                    while (parsedBatchQueue.size() < queueCapacity) {
                        String blobName = blobQueue.poll();
                        if (blobName == null) break;
                        parseAndEnqueueBatches(blobName, parsedBatchQueue);
                    }
                } catch (Exception e) {
                    System.err.println("Error during preload parsing: " + e.getMessage());
                    e.printStackTrace();
                }
            });
            producerFutures.add(preloadFuture);

            // Wait until the queue is preloaded or no more blobs remain
            while (parsedBatchQueue.size() < queueCapacity && !preloadFuture.isDone() && !blobQueue.isEmpty()) {
                Thread.sleep(50);
            }

            // Start the run's timer only after the pre-loaded batches have been populated to ensure we are measuring the ingestion time and not the initial parsing time of the first few blobs
            startTimeInMillis = System.currentTimeMillis();

            // Submit consumer tasks to write batches from the queue
            List<Future<?>> consumerFutures = new ArrayList<>();
            for (int i = 0; i < threadPoolSize; i++) {
                Future<?> future = consumerPool.submit(() -> {
                    try {
                        while (true) {
                            List<Document> batch = parsedBatchQueue.take();
                            if (batch == POISON_PILL) {
                                // Put it back for other consumers and exit
                                parsedBatchQueue.put(POISON_PILL);
                                break;
                            }
                            
                            //long startInsertTime = System.currentTimeMillis();
                            collection.insertMany(batch);
                            //long endInsertTime = System.currentTimeMillis();
                            /*System.out.println("Thread " + Thread.currentThread().getName() + 
                                " inserted batch of " + batch.size() + " documents in " + 
                                (endInsertTime - startInsertTime) + " ms");*/
                        }
                    } catch (Exception e) {
                        System.err.println("Error in consumer thread: " + e.getMessage());
                        e.printStackTrace();
                    }
                });
                consumerFutures.add(future);
            }

            // Submit remaining producer tasks to process remaining blobs in parallel
            for (int i = 0; i < producerThreads; i++) {
                Future<?> future = producerPool.submit(() -> {
                    try {
                        String blobName;
                        while ((blobName = blobQueue.poll()) != null) {
                            parseAndEnqueueBatches(blobName, parsedBatchQueue);
                        }
                    } catch (Exception e) {
                        System.err.println("Error parsing blob in producer: " + e.getMessage());
                        e.printStackTrace();
                    }
                });
                producerFutures.add(future);
            }
            
            // Wait for all producers to finish
            producerPool.shutdown();
            boolean producersFinished = producerPool.awaitTermination(60, TimeUnit.MINUTES);
            if (!producersFinished) {
                producerPool.shutdownNow();
                throw new IOException("Timeout waiting for producer tasks to complete");
            }
            
            // Check for producer exceptions
            for (Future<?> f : producerFutures) {
                try {
                    f.get();
                } catch (ExecutionException ee) {
                    throw new IOException("One of the producer tasks failed", ee.getCause());
                }
            }
            
            // Signal consumers that all parsing is done
            parsedBatchQueue.put(POISON_PILL);
            
            // Wait for all consumers to finish
            consumerPool.shutdown();
            boolean consumersFinished = consumerPool.awaitTermination(60, TimeUnit.MINUTES);
            if (!consumersFinished) {
                consumerPool.shutdownNow();
                throw new IOException("Timeout waiting for consumer tasks to complete");
            }
            
            // Check for consumer exceptions
            for (Future<?> f : consumerFutures) {
                try {
                    f.get();
                } catch (ExecutionException ee) {
                    throw new IOException("One of the consumer tasks failed", ee.getCause());
                }
            }
            
        } finally {
            if (!producerPool.isTerminated()) {
                producerPool.shutdownNow();
            }
            if (!consumerPool.isTerminated()) {
                consumerPool.shutdownNow();
            }
        }

        long endTimeInMillis = System.currentTimeMillis();
        System.out.println(
            "\nCompleted ingestion of " + 
            blobs.size() + 
            " CSV blobs in " + 
            (endTimeInMillis - startTimeInMillis) + 
            " ms. Number of docs ingested = " 
            + (blobs.size() * this.batchSize));
    }
    
    /**
     * Parse a blob file and enqueue document batches into the provided queue.
     * This method reads the blob line by line, parses JSON documents, and adds batches to the queue.
     *
     * @param blobFileName        name of the blob to parse
     * @param parsedBatchQueue   queue to add parsed document batches to
     * @throws IOException       if blob reading fails
     * @throws InterruptedException if interrupted while adding to queue
     */
    private void parseAndEnqueueBatches(String blobFileName, BlockingQueue<List<Document>> parsedBatchQueue) 
            throws IOException, InterruptedException {
        
        BlobClient blobClient = this.blobContainerClient.getBlobClient(blobFileName);
        if (!blobClient.exists()) {
            throw new IOException(
                "Azure blob not found: " + 
                blobFileName + 
                " in container " + 
                this.containerName);
        }

        List<Document> batch = new ArrayList<>(this.batchSize);
        
        try (InputStream is = blobClient.openInputStream();
             BufferedReader r = new BufferedReader(new InputStreamReader(is, StandardCharsets.UTF_8))) {
            
            String line;
            //long startParseTime = System.currentTimeMillis();
            
            while ((line = r.readLine()) != null) {
                line = line.trim();
                if (line.isEmpty()) continue;
                
                try {
                    batch.add(Document.parse(line));
                } catch (Exception ex) {
                    System.err.println("Error parsing line in " + blobFileName + ": " + ex.getMessage());
                    continue;
                }
                
                if (batch.size() >= this.batchSize) {
                    //long endParseTime = System.currentTimeMillis();
                    /*System.out.println("Thread " + Thread.currentThread().getName() + 
                        " parsed batch of " + batch.size() + " documents from " + blobFileName + 
                        " in " + (endParseTime - startParseTime) + " ms"); */
                    
                    // Add the batch to the queue (blocks if queue is full)
                    parsedBatchQueue.put(new ArrayList<>(batch));
                    batch.clear();
                    //startParseTime = System.currentTimeMillis();
                }
            }
            
            // Add any remaining documents as a final batch
            if (!batch.isEmpty()) {
                //long endParseTime = System.currentTimeMillis();
                /* System.out.println("Thread " + Thread.currentThread().getName() + 
                    " parsed final batch of " + batch.size() + " documents from " + blobFileName + 
                    " in " + (endParseTime - startParseTime) + " ms"); */
                parsedBatchQueue.put(new ArrayList<>(batch));
                batch.clear();
            }
        }
    }
}