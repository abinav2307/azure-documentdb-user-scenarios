package com.vcore.datawriter;

import com.mongodb.client.MongoCollection;
import com.mongodb.client.model.InsertManyOptions;
import com.vcore.datagenerator.JsonDocumentGenerator;
import com.vcore.datagenerator.JsonDocumentGenerator.FieldSpec;
import org.bson.Document;

import java.util.ArrayList;
import java.util.List;

/**
 * Helper that can generate JSON documents from a KBankJsonDocumentGenerator and ingest them into MongoDB.
 */
public class JSONDataWriterHelper implements Runnable {

    private final MongoCollection<Document> collection;
    private final List<FieldSpec> specs;
    private final JsonDocumentGenerator generator;
    private int numDocsPerThread;

    public JSONDataWriterHelper(MongoCollection<Document> collection,
                                     List<FieldSpec> specs,
                                     JsonDocumentGenerator generator,
                                     int numDocsPerThread) {
        this.collection = collection;
        this.specs = specs;;
        this.generator = generator;
        this.numDocsPerThread = numDocsPerThread;
    }

    /**
     * Generate the requested number of JSON documents using the configured generator and specs,
     * returning them as a list of org.bson.Document.
     *
     * @param numDocuments number of documents to generate
     * @return list of Documents (empty if numDocuments <= 0)
     */
    public List<Document> generateJSONDocuments(int numDocuments) {
        if (numDocuments <= 0) return new ArrayList<>();
        List<Document> out = new ArrayList<>(numDocuments);
        for (int i = 0; i < numDocuments; i++) {
            try {
                Document doc = generator.getJsonDocument(specs);
                out.add(doc);
            } catch (Exception ex) {
                // skip malformed and continue
                ex.printStackTrace();
            }
        }
        return out;
    }

    /**
     * Generate `batchSize` documents and insert them into the configured MongoCollection.
     *
     * @param batchSize number of documents to generate and insert
     */
    public void ingestDocumentsIntovCore(int batchSize) {
        List<Document> docs = generateJSONDocuments(batchSize);
        collection.insertMany(docs, new InsertManyOptions().ordered(false));
    }

    @Override
    public void run() {
        try {
            ingestDocumentsIntovCore(this.numDocsPerThread);
        } catch (Exception e) {
            e.printStackTrace();
        }
    }
}