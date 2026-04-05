package com.vcore.datawriter;

import com.azure.storage.blob.specialized.AppendBlobClient;
import com.mongodb.client.MongoCollection;
import org.bson.Document;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.ArrayList;

public class CSVDataWriterFromChunksHelper implements Runnable {
        private final long startOffset;
        private final long endOffset;
        private final int taskId;
        private final AppendBlobClient appendBlobClient;
        private final MongoCollection<Document> collection;

        public CSVDataWriterFromChunksHelper(
            long startOffset, 
            long endOffset, 
            int taskId,
            AppendBlobClient appendBlobClient,
            MongoCollection<Document> collection) {
                this.startOffset = startOffset;
                this.endOffset = endOffset;
                this.taskId = taskId;

                this.appendBlobClient = appendBlobClient;
                this.collection = collection;
        }
        
        @Override
        public void run() {
            try {
                processChunk();
            } catch (Exception e) {
                System.err.printf("Task %d failed: %s%n", taskId, e.getMessage());
            }
        }
        
        private void processChunk() throws IOException {
            if (startOffset > endOffset) {
                return; // Empty chunk
            }
            
            long chunkSize = endOffset - startOffset + 1;
            
            // Download the chunk
            byte[] chunkData = new byte[(int) chunkSize];
            try (var inputStream = appendBlobClient.openInputStream()) {
                inputStream.skip(startOffset);
                int bytesRead = inputStream.read(chunkData);
                
                if (bytesRead <= 0) {
                    return; // No data to process
                }
                
                // Adjust chunk data to actual bytes read
                if (bytesRead < chunkData.length) {
                    byte[] actualData = new byte[bytesRead];
                    System.arraycopy(chunkData, 0, actualData, 0, bytesRead);
                    chunkData = actualData;
                }
            }
            
            // Handle partial lines at chunk boundaries
            String chunkText = new String(chunkData, StandardCharsets.UTF_8);
            String[] lines = chunkText.split("\\r?\\n", -1);
            
            // For chunks that don't start at the beginning, skip the first potentially partial line
            int startLineIndex = (startOffset > 0) ? 1 : 0;
            
            // For chunks that don't end at the end, skip the last potentially partial line
            int endLineIndex = (endOffset < appendBlobClient.getProperties().getBlobSize() - 1) 
                             ? lines.length - 1 
                             : lines.length;
            
            List<Document> batch = new ArrayList<>();
            // Process complete lines in this chunk
            for (int i = startLineIndex; i < endLineIndex; i++) {
                String line = lines[i].trim();
                if (!line.isEmpty()) {
                    try {
                        batch.add(Document.parse(line));
                    } catch (Exception e) {
                        System.err.printf("Task %d: Error processing line: %s%n", taskId, e.getMessage());
                    }
                }
            }

            this.collection.insertMany(batch);
            batch.clear();
        }
    }