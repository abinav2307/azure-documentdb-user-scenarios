package com.vcore.datawriter;

import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoDatabase;
import com.vcore.datagenerator.JsonDocumentGenerator;
import com.vcore.datagenerator.JsonDocumentGenerator.FieldSpec;
import org.bson.Document;

import java.nio.file.Path;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.*;

/**
 * Utility to generate JSON documents and ingest them into MongoDB in parallel.
 */
public class JSONDataWriter {

    private final int threadPoolSize;
    private final int numThreadsForIngestion;
    private final int numDocsPerThread;
    private final String mongoConnectionString;
    private final String databaseName = "sampleDb";
    private final String collectionName = "sampleCollection";

    public JSONDataWriter(int threadPoolSize,
                               int numThreadsForIngestion,
                               int numDocsPerThread,
                               String mongoConnectionString) {
        
        this.threadPoolSize = threadPoolSize;
        this.numThreadsForIngestion = numThreadsForIngestion;
        this.numDocsPerThread = numDocsPerThread;
        this.mongoConnectionString = Objects.requireNonNull(mongoConnectionString, "mongoConnectionString");
    }

    /**
     * Create MongoCollection, spawn worker tasks (up to numThreadsForIngestion) and ingest generated documents.
     *
     * This method will block until all tasks complete or the timeout elapses.
     *
     * @throws Exception on any error (IO / Mongo / interrupted)
     */
    public void generateDocumentsAndIngest() throws Exception {
        // create mongo collection
        try (MongoClient mongoClient = MongoClients.create(mongoConnectionString)) {
            
            MongoDatabase db = mongoClient.getDatabase(databaseName);
            MongoCollection<Document> collection = db.getCollection(collectionName);

            // prepare generator and schema (uses default schema file)
            JsonDocumentGenerator generator = new JsonDocumentGenerator();
            List<FieldSpec> specs = generator.readSchema(Path.of("schema.csv"));
            Document sampleDoc = generator.getJsonDocument(specs);
            // Remove _id so each copy gets a new auto-generated _id
            sampleDoc.remove("_id");

            long startTimeInMillis = System.currentTimeMillis();
            ExecutorService pool = Executors.newFixedThreadPool(threadPoolSize);
            try {
                for (int i = 0; i < numThreadsForIngestion * numDocsPerThread; i++) {
                    final int workerId = i;
                    pool.submit(() -> {
                        try {
                            // Create a new Document object from the original sampleDoc
                            Document doc = new Document(sampleDoc);
                            collection.insertOne(doc);   
                        } catch (Exception ex) {
                            System.err.println("Worker " + workerId + " failed: " + ex.getMessage());
                            throw new RuntimeException("Worker " + workerId + " failed", ex);
                        }
                    });
                }
                
                pool.shutdown();
                boolean finished = pool.awaitTermination(60, TimeUnit.MINUTES);
                if (!finished) {
                    pool.shutdownNow();
                    throw new Exception("Timeout waiting for generation/ingestion tasks to complete; forced shutdown.");
                }
            } finally {
                if (!pool.isTerminated()) pool.shutdownNow();
            }

            long endTimeInMillis = System.currentTimeMillis();
            System.out.println("Completed generation and ingestion of " + (numThreadsForIngestion * numDocsPerThread) +
                    " documents in " + (endTimeInMillis - startTimeInMillis) + " ms");
        }
    }
}