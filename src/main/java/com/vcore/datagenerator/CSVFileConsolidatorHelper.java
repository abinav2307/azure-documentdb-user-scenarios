package com.vcore.datagenerator;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;

import com.azure.storage.blob.BlobClient;
import com.azure.storage.blob.BlobContainerClient;
import com.azure.storage.blob.specialized.AppendBlobClient;

public class CSVFileConsolidatorHelper implements Runnable  {

    private BlobContainerClient sourceContainer;
    private AppendBlobClient consolidatedBlob;
    private String blobFileName;

    public CSVFileConsolidatorHelper(
        BlobContainerClient sourceContainer,
        AppendBlobClient consolidatedBlob,
        String blobFileName) {
        
            this.sourceContainer = sourceContainer;
            this.consolidatedBlob = consolidatedBlob;
            this.blobFileName = blobFileName;
    }

    /**
     * Reads all blobs in each container whose names start with "csv_" and appends their contents
     * to a blob named "csvfilesconsolidated.csv" in the "containerconsolidated" container.
     * Reads the entire blob file and appends it as a block.
     */
    public void consolidateCSVBlobsFromContainers() throws IOException {
        
        // Get blob client for the current file
        BlobClient sourceBlob = this.sourceContainer.getBlobClient(this.blobFileName);
        
        try {
            // Download blob content
            ByteArrayOutputStream blobContent = new ByteArrayOutputStream();
            sourceBlob.downloadStream(blobContent);
            byte[] blobData = blobContent.toByteArray();
            
            // Append this blob's content directly to consolidated file
            ByteArrayInputStream blobInputStream = new ByteArrayInputStream(blobData);
            this.consolidatedBlob.appendBlock(blobInputStream, blobData.length);
            
            // Add a newline separator between files
            String separator = System.lineSeparator();
            ByteArrayInputStream separatorStream = new ByteArrayInputStream(separator.getBytes(StandardCharsets.UTF_8));
            this.consolidatedBlob.appendBlock(separatorStream, separator.length());
            
            System.out.println("Successfully appended: " + this.blobFileName);
            
        } catch (Exception e) {
            System.err.println("Error processing blob " + this.blobFileName + ": " + e.getMessage());
        }
    }

    public void run() {
        try {
            consolidateCSVBlobsFromContainers();
        } catch (IOException e) {
            e.printStackTrace();
        }
    }   
}
