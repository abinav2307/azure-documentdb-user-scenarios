package com.vcore.datagenerator;

import org.apache.poi.openxml4j.exceptions.InvalidFormatException;

import java.io.*;
import java.nio.charset.StandardCharsets;
import java.util.List;

import com.azure.storage.blob.BlobContainerClient;
import com.azure.storage.blob.specialized.BlockBlobClient;

/**
 * Runnable CSV writer that uses KBankJsonDocumentGenerator to produce sample JSON documents
 * and write them (one JSON document per line) to either Azure Blob Storage or a local file.
 *
 * To write to Blob Storage provide a non-null blobConnectionString and containerName; otherwise
 * the generator falls back to writing a local file named "csv_<threadNum>".
 */
public class CSVFileGeneratorHelper implements Runnable {

    private final int numDocumentsToGenerate;
    private final int threadNum;
    
    // Optional Azure Blob settings
    private final String blobConnectionString;
    private String containerName;
    private JsonDocumentGenerator gen;
    private List<JsonDocumentGenerator.FieldSpec> specs;
    private BlobContainerClient blobContainerClient;
    private boolean overwriteExistingData;

    public CSVFileGeneratorHelper(
    String blobConnectionString,
            int numDocumentsToGenerate, 
            int threadNum, 
            String containerName,
            JsonDocumentGenerator gen,
            List<JsonDocumentGenerator.FieldSpec> specs,
            BlobContainerClient blobContainerClient,
            boolean overwriteExistingData) {

        this.blobConnectionString = blobConnectionString;
        this.numDocumentsToGenerate = numDocumentsToGenerate;
        this.threadNum = threadNum;
        this.containerName = containerName;
        this.gen = gen;
        this.specs = specs;
        this.blobContainerClient = blobContainerClient;
        this.overwriteExistingData = overwriteExistingData;
    }

    /**
     * Generate the CSV (JSON-lines) using the KBankJsonDocumentGenerator and upload to blob (if configured)
     * or write to a local file named "csv_<threadNum>".
     */
    public void generateCSVFileOfSampleData() throws IOException, InvalidFormatException {
        if (blobConnectionString != null && this.containerName != null && !blobConnectionString.isBlank() && !this.containerName.isBlank()) {
            uploadToBlob(this.gen, this.specs);
            //uploadEmbeddingDocsToBlob(gen, specs);
        }
    }

    private void uploadToBlob(
        JsonDocumentGenerator gen, 
        List<JsonDocumentGenerator.FieldSpec> specs) throws IOException {
        
        String blobName = "csv_" + threadNum;
        BlockBlobClient blockBlob = this.blobContainerClient.getBlobClient(blobName).getBlockBlobClient();

        try (OutputStream os = blockBlob.getBlobOutputStream(this.overwriteExistingData);
            BufferedWriter w = new BufferedWriter(new OutputStreamWriter(os, StandardCharsets.UTF_8))) {
            for (int i = 0; i < numDocumentsToGenerate; i++) {
                String json = gen.getJsonDocument(specs).toJson();
                w.write(json);
                w.newLine();
            }
            w.flush();
        }
    }

    @Override
    public void run() {
        try {
            generateCSVFileOfSampleData();
        } catch (Exception e) {
            e.printStackTrace();
        }
    }
}