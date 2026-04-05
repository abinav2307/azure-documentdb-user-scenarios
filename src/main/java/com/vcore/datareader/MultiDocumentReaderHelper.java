package com.vcore.datareader;

import com.mongodb.client.MongoCollection;
import org.bson.Document;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

/**
 * Helper to read documents by key from a MongoCollection.
 * Now finds all documents matching the key and pages through the server-side cursor.
 */
public class MultiDocumentReaderHelper implements Runnable {

    private final MongoCollection<Document> collection;
    private final String keyToFind;
    private volatile List<Document> result;

    public MultiDocumentReaderHelper(
        MongoCollection<Document> collection,
        String keyToFind) {

        this.collection = Objects.requireNonNull(collection, "collection must not be null");
        this.keyToFind = Objects.requireNonNull(keyToFind, "key must not be null");
        if (this.keyToFind.isBlank()) throw new IllegalArgumentException("key must not be empty");
    }

    /**
     * Find and return all documents matching the configured key field.
     * Iterates through the server-side cursor (uses batchSize to page results).
     *
     * @return list of matching documents (empty list if none)
     */
    public Integer findByKey() {
        
        long startTimeInMillis = System.currentTimeMillis();
        List<Document> docs = this.collection.find(new Document("key", this.keyToFind)).batchSize(1000000).into(new ArrayList<>());
        long endTimeInMillis = System.currentTimeMillis();
        
        System.out.println(
            "Retrieved " + 
            docs.size() +
            " documents for key : " +
            this.keyToFind +
            " in : " + 
            (endTimeInMillis - startTimeInMillis) + 
            " ms.");

        return 1;
    }

    /**
     * Run an explain on the find query (with optional limit) and return the explain document.
     * Also prints the explain output to stdout.
     *
     * @param numDocsToReturn limit to pass to the find before explain (use 0 or negative for no limit)
     * @return explain Document returned by the server
     */
    public Integer findByKey(int numDocsToReturn) {
        Document filter = new Document("key", this.keyToFind);
        List<Document> docs = new ArrayList<>();
        long start = System.currentTimeMillis();
        
        try {
            if (numDocsToReturn > 0) {
                long startTimeInMillis = System.currentTimeMillis();
                
                docs = this.collection.find(filter).limit(numDocsToReturn).batchSize(numDocsToReturn).into(new ArrayList<>());
                
                long endTimeInMillis = System.currentTimeMillis();
                System.out.println(
                    "Retrieved " + docs.size() + 
                    " documents for key : " +
                    this.keyToFind +
                    " in : " + 
                    (endTimeInMillis - startTimeInMillis) + 
                    " ms.");

            } else {
                System.out.println("Failed to retrieve documents for key:\n" + this.keyToFind);
            }

        } catch (Exception e) {
            throw new RuntimeException("Failed to obtain explain for key: " + keyToFind, e);
        }
        
        long end = System.currentTimeMillis();

        System.out.println("Execution and explain completed in: " + (end - start) + " ms");

        return 1;
    }

    @Override
    public void run() {
        try {
            findByKey();
        } catch (Exception e) {
            e.printStackTrace();
        }
    }

    /**
     * After run() completes, call this to retrieve the found documents (may be empty).
     */
    public List<Document> getResult() {
        return result;
    }
}