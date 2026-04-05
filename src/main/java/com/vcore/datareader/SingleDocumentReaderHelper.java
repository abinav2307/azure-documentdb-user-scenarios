package com.vcore.datareader;

import com.mongodb.client.MongoCollection;
import org.bson.Document;

/**
 * Helper to read a single document by key from a MongoCollection.
 * Constructor requires a MongoCollection<Document> and the document key to look up.
 * Now implements Runnable; run() calls findByKey().
 */
public class SingleDocumentReaderHelper implements Runnable {

    private final MongoCollection<Document> collection;
    private final String keyToFind;
    private volatile Document result;

    public SingleDocumentReaderHelper(
        MongoCollection<Document> collection,
        String keyToFind) {

        this.collection = collection;
        this.keyToFind = keyToFind;
    }

    /**
     * Find and return the first document matching the configured key field.
     * This assumes documents use a field named "key". Adjust the filter as needed.
     *
     * @return the matching Document or null if not found
     */
    public Document findByKey() {
        return collection.find(new Document("key", this.keyToFind)).first();
    }

    @Override
    public void run() {
        try {
            //long startTimeInMillis = System.currentTimeMillis();
            this.result = this.findByKey();
            //long endTimeInMillis = System.currentTimeMillis();
            //System.out.println("Completed retrieval of single document for key: " + this.keyToFind + "in " + (endTimeInMillis - startTimeInMillis) + " ms");
        } catch (Exception e) {
            e.printStackTrace();
        }
    }

    /**
     * After run() completes, call this to retrieve the found document (may be null).
     */
    public Document getResult() {
        return result;
    }
}