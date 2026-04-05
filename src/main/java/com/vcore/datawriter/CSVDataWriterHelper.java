package com.vcore.datawriter;

import com.azure.storage.blob.BlobClient;
import com.azure.storage.blob.BlobContainerClient;
import com.mongodb.client.MongoCollection;
import org.bson.Document;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;

/**
 * Runnable helper that can ingest newline-delimited JSON files (local, remote URL, or Azure blob) into a MongoCollection.
 */
public class CSVDataWriterHelper implements Runnable {

    private final MongoCollection<Document> collection;
    private final String filename;
    private final int batchSize;
    private String containerName;

    private BlobContainerClient blobContainerClient;

    public CSVDataWriterHelper(
        MongoCollection<Document> collection, 
        String filename, 
        int batchSize, 
        BlobContainerClient blobContainerClient,
        String containerName) {

            this.collection = collection;
            this.filename = filename;
            this.batchSize = Math.max(1, batchSize);
            this.blobContainerClient = blobContainerClient;
            this.containerName = containerName;
    }

    /**
     * Read the given blobFileName (can be a local path, an http/https URL, or a blob name in the configured container)
     * line-by-line, parse each line as a JSON document and insert into the provided MongoCollection in batches.
     *
     * If blobFileName is not a URL and not an existing local path, it will be treated as a blob name inside the
     * configured Azure container (containerName). The Azure connection string is read from the AZURE_STORAGE_CONNECTION_STRING
     * environment variable first, and falls back to the embedded blobConnectionString field.
     *
     * @param collection   MongoCollection to insert into
     * @param blobFileName local path, http(s) URL, or blob name inside configured container
     * @throws IOException on I/O errors
     */
    public void ingestDataFromFile(MongoCollection<Document> collection, String blobFileName) throws IOException {
        
        List<Document> batch = new ArrayList<>(this.batchSize);

        BlobClient blobClient = this.blobContainerClient.getBlobClient(blobFileName);
        if (!blobClient.exists()) {
            throw new IOException("Azure blob not found: " + blobFileName + " in container " + this.containerName);
        }

        // Read into memory first and then parse the document instead of reading line by line from Blob
        try (InputStream is = blobClient.openInputStream();
                BufferedReader r = new BufferedReader(new InputStreamReader(is, StandardCharsets.UTF_8))) {
            String line;
            long startTimeInMillis = System.currentTimeMillis();
            while ((line = r.readLine()) != null) {
                line = line.trim();
                if (line.isEmpty()) continue;
                try {
                    Document doc = Document.parse(line);
                    batch.add(doc);
                } catch (Exception ex) {
                    ex.printStackTrace();
                    continue;
                }
                if (batch.size() >= this.batchSize) {
                    long endTimeInMillis = System.currentTimeMillis();
                    System.out.println("Time spent parsing batch of " + batch.size() + " documents: " + (endTimeInMillis - startTimeInMillis) + " ms"); 
                    
                    long startTimeForInsertInMillis = System.currentTimeMillis();
                    this.collection.insertMany(batch);
                    long endTimeForInsertInMillis = System.currentTimeMillis();
                    System.out.println("Time spent inserting batch of " + batch.size() + " documents: " + (endTimeForInsertInMillis - startTimeForInsertInMillis) + " ms");
                    batch.clear();
                }
            }
        }

        if (!batch.isEmpty()) {
            //collection.insertMany(batch);
            batch.clear();
        }
    }

    public void ingestDataFromFileInChunks() {
        
    }

    @Override
    public void run() {
        try {
            ingestDataFromFile(collection, filename);
        } catch (IOException e) {
            e.printStackTrace();
        }
    }
}