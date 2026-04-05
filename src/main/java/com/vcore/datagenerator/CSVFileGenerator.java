package com.vcore.datagenerator;

import java.io.IOException;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import com.azure.storage.blob.BlobContainerClient;
import com.azure.storage.blob.BlobServiceClient;
import com.azure.storage.blob.BlobServiceClientBuilder;
import com.vcore.datagenerator.JsonDocumentGenerator.FieldSpec;

public class CSVFileGenerator {

    private String blobConnectionString;
    private int batchSize;
    private int threadPoolSize;
    private int numThreadsForFileGeneration;
    private BlobServiceClient blobServiceClient;
    private BlobContainerClient blobContainerClient;
    private String containerName;

    public CSVFileGenerator(
        String blobCoStringnnectionString,
        String containerName, 
        int batchSize, 
        int numThreadsForFileGeneration,
        int threadPoolSize) throws IOException {

        this.blobConnectionString = blobCoStringnnectionString;
        this.containerName = containerName;
        this.batchSize = Math.max(1, batchSize);
        this.numThreadsForFileGeneration = Math.max(1, numThreadsForFileGeneration);
        this.threadPoolSize = Math.max(1, threadPoolSize);

        this.blobServiceClient = new BlobServiceClientBuilder()
            .connectionString(this.blobConnectionString)
            .buildClient();

        this.blobContainerClient = blobServiceClient.getBlobContainerClient(this.containerName);

        if (!this.blobContainerClient.exists()) {
            throw new IOException("Azure container does not exist: " + this.containerName);
        }
    }

    public void generateCSVFilesAndWriteToBlob() throws Exception {
        
        // prepare generator and schema (uses default schema file)
        JsonDocumentGenerator generator = new JsonDocumentGenerator();
        List<FieldSpec> specs = generator.readSchema(Path.of("schema.csv"));
        
		ExecutorService es = Executors.newFixedThreadPool(this.threadPoolSize);

        long startTimeInMillis = System.currentTimeMillis();
		for (int i = 0; i < this.numThreadsForFileGeneration; i++) {
			CSVFileGeneratorHelper gen = new CSVFileGeneratorHelper(
                this.blobConnectionString,
                this.batchSize, 
                i, 
                this.containerName, 
                generator, 
                specs, 
                this.blobContainerClient,
                true);

			es.submit(gen);
		}
		es.shutdown();
		try {
			es.awaitTermination(1, TimeUnit.HOURS);
		} catch (InterruptedException e) {
			e.printStackTrace();
		}

        long endTimeInMillis = System.currentTimeMillis();
        System.out.println("Completed " + this.numThreadsForFileGeneration + " file(s) of approx. " + this.batchSize + " documents each in " + (endTimeInMillis - startTimeInMillis) + " ms");
    }

    public void generateSingleCSVFileAndWriteToBlob() throws Exception {
        
        JsonDocumentGenerator generator = new JsonDocumentGenerator();
        List<FieldSpec> specs = generator.readSchema(Path.of("schema.csv"));
        
        long startTimeInMillis = System.currentTimeMillis();
        for (int i = 0; i < this.numThreadsForFileGeneration; i++) {
			CSVFileGeneratorHelper gen = new CSVFileGeneratorHelper(
                this.blobConnectionString,
                this.batchSize, 
                0, 
                this.containerName, 
                generator, 
                specs, 
                this.blobContainerClient,
                false);

            gen.generateCSVFileOfSampleData();
        }

        long endTimeInMillis = System.currentTimeMillis();
        System.out.println("Completed " + this.numThreadsForFileGeneration + " file(s) of approx. " + this.batchSize + " documents each in " + (endTimeInMillis - startTimeInMillis) + " ms");
    }
}
