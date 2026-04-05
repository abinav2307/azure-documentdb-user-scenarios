package com.vcore.datareader;

import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoDatabase;
import com.vcore.datagenerator.JsonDocumentGenerator;

import org.bson.Document;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.*;

/**
 * Utility to obtain keys to read from the generator.
 */
public class SingleDocumentReader {

    private int numberOfRunsInParallel;
    private int keysToRead;
    private MongoCollection<Document> collection;

    public SingleDocumentReader(String mongoConnectionString, int numberOfRunsInParallel) {
        this.numberOfRunsInParallel = numberOfRunsInParallel;
        this.keysToRead = JsonDocumentGenerator.getNumGUIDS();

        MongoClient mongoClient = MongoClients.create(mongoConnectionString);
        MongoDatabase db = mongoClient.getDatabase("sampleDb");
        this.collection = db.getCollection("sampleCollection");    
    }

    /**
     * Execute single-document reads in parallel. Creates a thread pool sized to the number of keys
     * and for each key creates a KBankSingleDocumentReaderHelper and calls findByKey() in a worker thread.
     */
    public void executeEachRun(ExecutorService pool) throws Exception {
    
        List<Future<?>> futures = new ArrayList<>(this.keysToRead);

        for (int eachKeyToRead = 0; eachKeyToRead < 5000; eachKeyToRead++) {
            final String k = JsonDocumentGenerator.pickGuid();
            SingleDocumentReaderHelper helper = new SingleDocumentReaderHelper(this.collection, k);
            futures.add(pool.submit(helper));
        }

        // Convert to CompletableFuture for better composition
        CompletableFuture<?>[] cfs = futures.stream()
            .map(f -> CompletableFuture.supplyAsync(() -> {
                try {
                    return f.get();
                } catch (Exception e) {
                    throw new CompletionException(e);
                }
            }))
            .toArray(CompletableFuture[]::new);
        
        // Wait for all in parallel
        try {
            CompletableFuture.allOf(cfs).join();
        } catch (CompletionException ce) {
            throw new IOException("Some read operations failed", ce);
        }
    }

    public void executeSingleDocumentReadsInParallel() throws Exception {

        int poolSize = Math.max(1, this.numberOfRunsInParallel);
        ExecutorService pool = Executors.newFixedThreadPool(poolSize);
        
        while(true) {
            executeEachRun(pool);
        }
    }
}