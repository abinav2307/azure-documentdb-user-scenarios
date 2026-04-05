package com.vcore.datagenerator;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.List;

import com.vcore.datagenerator.JsonDocumentGenerator.FieldSpec;
import com.vcore.datawriter.CSVDataWriter;
import com.vcore.datawriter.CSVDataPointWriter;
import com.vcore.datawriter.JSONDataWriter;

import com.vcore.datareader.SingleDocumentReader;

import org.bson.Document;

public class Create {

	/**
	 * The mode in which this application is running
	 * "DataGenerator" or "DataIngestor" or "DataReader"
	 */
	private static String AppMode;

	/**
	 * The source of the data to generate and/or write to vCore
	 * "CSV" or "Parquet" or "Delta"
	 */
	private static String DataSourceType;

	/**
	 * The maximum thread pool size.
	 */
	private static int ThreadPoolSize;

	/**
     * The degree of parallelism with which to insert documents for the benchmarking run.
     */
    private static int NumThreadsForGenerationOrIngestion;
    
	/**
     * The number of documents for each thread to insert.
     */
    private static int NumDocumentsPerThreadOrBatchSizeForWrite;

	/**
     * Connection String for the Cosmos DB for MongoDB vCore cluster
     */
    private static String MongovCoreConnectionString;

	/**
     * Connection String for the Cosmos DB for MongoDB vCore cluster
     */
    private static String BlobContainerName;

	/**
     * Connection String for the Azure Blob Storage container that stores the pre-generated CSV files for batch inserts in the specified size
     */
	private static String BlobConnectionString;

	public static void main(String[] args) throws Exception {
    	
		if (args.length > 0) {
    		AppMode = args[0];
    	} if (args.length > 1) {
    		DataSourceType = args[1];
    	} if (args.length > 2) {
    		NumThreadsForGenerationOrIngestion = Integer.parseInt(args[2]);
    	} if (args.length > 3) {
    		ThreadPoolSize = Integer.parseInt(args[3]);
    	} if (args.length > 4) {
    		NumDocumentsPerThreadOrBatchSizeForWrite = Integer.parseInt(args[4]);
    	} if (args.length > 5) {
    		MongovCoreConnectionString = Files.readString(Paths.get(args[5])).trim();
    	}  if (args.length > 6) {
    		BlobContainerName = args[6];
    	} if (args.length > 7) {
			BlobConnectionString = Files.readString(Paths.get(args[7])).trim();
		}	
		
		try {
			if (AppMode.equals("DataGenerator")) {
				dataGenerator(DataSourceType);
			} else if (AppMode.equals("DataConsolidator")) {
				dataConsolidator();
			} else if (AppMode.equals("DataIngestor")) {
				dataIngestor(DataSourceType);
			} else if (AppMode.equals("DataIngestor-PointWrites")) {
				dataPointIngestor(DataSourceType);
			}  else if (AppMode.equals("DataReader-SingleDocument")) {
				dataReader(MongovCoreConnectionString);
			}
		} catch (IOException e) {
			e.printStackTrace();
		}		
	}

	public static void generateJSONFile() {
		Path schemaPath = Path.of("schema.csv");
		JsonDocumentGenerator gen = new JsonDocumentGenerator();
		try {
			List<FieldSpec> specs = gen.readSchema(schemaPath);
			for (int i = 0; i < NumDocumentsPerThreadOrBatchSizeForWrite; i++) {
				Document json = gen.getJsonDocument(specs);
				System.out.println(json);
			}
		} catch (Exception e) {
			e.printStackTrace();
		}
	}

	public static void dataGenerator(String dataSourceType) throws Exception {
		if (dataSourceType.equals("CSV")) {
			generateCSVFilesInParallel(dataSourceType);
		} else if (dataSourceType.equals("Single-CSV")) {
			generateCSVFilesInParallel(dataSourceType);
		} 
	}

	public static void dataConsolidator() throws Exception {

		List<String> containerNames = List.of("containervm2", "containervm3", "containervm4", "containervm5");

		for (String eachContainerName : containerNames) {
			CSVFileConsolidator consolidator = new CSVFileConsolidator(BlobConnectionString, eachContainerName, ThreadPoolSize);
			consolidator.consolidateCSVBlobsFromContainers();
		}		
	}

	/**
	 * Ingests CSV files from the specified directory (or current working directory if null)
	 */
	public static void generateCSVFilesInParallel(String dataSourceType) throws Exception {
		CSVFileGenerator csvFileGenerator = new CSVFileGenerator(
			BlobConnectionString,
			BlobContainerName, 
			NumDocumentsPerThreadOrBatchSizeForWrite, 
			NumThreadsForGenerationOrIngestion, 
			ThreadPoolSize);

		if (dataSourceType.equals("Single-CSV")) {	
			csvFileGenerator.generateSingleCSVFileAndWriteToBlob();
		} else {
			//csvFileGenerator.generateCSVFilesWithEmbeddingsAndWriteToBlob();
			csvFileGenerator.generateCSVFilesAndWriteToBlob();
		}
	}

	public static void dataIngestor(String dataSourceType) throws IOException {
		if (dataSourceType.equals("CSV")) {
			readCSVFilesAndIngestIntovCore("Bulk");
		} else if (dataSourceType.equals("JSON")) {
			createJsonDocumentsAndIngestIntovCore();
		}
	}

	public static void dataPointIngestor(String dataSourceType) throws IOException {
		if (dataSourceType.equals("CSV")) {
			readCSVFilesAndIngestIntovCore("Point");
		}
	}

	
	public static void dataReader(String mongoConnectionString){
		SingleDocumentReader reader = new SingleDocumentReader(mongoConnectionString, ThreadPoolSize);
		try {
			reader.executeSingleDocumentReadsInParallel();
		} catch (Exception e) {
			e.printStackTrace();
		}
	}

	private static void readCSVFilesAndIngestIntovCore(String bulkOrPoint) throws IOException {
		
		CSVDataWriter writer;
		CSVDataPointWriter pointwriter;

		if (bulkOrPoint.equals("Bulk")) {
			writer = new CSVDataWriter(
				NumThreadsForGenerationOrIngestion,
				BlobConnectionString,
				MongovCoreConnectionString, 
				NumDocumentsPerThreadOrBatchSizeForWrite, 
				BlobContainerName);

			try {
				writer.readBlobsAndIngestTovCore(ThreadPoolSize);
			} catch (Exception e) {
				e.printStackTrace();
			}
		} else if (bulkOrPoint.equals("Point")) {
			pointwriter = new CSVDataPointWriter(
				NumThreadsForGenerationOrIngestion,
				BlobConnectionString,
				MongovCoreConnectionString, 
				NumDocumentsPerThreadOrBatchSizeForWrite, 
				BlobContainerName);

			try {
				pointwriter.readBlobsAndIngestTovCore(ThreadPoolSize);
			} catch (Exception e) {
				e.printStackTrace();
			}
		}
	}

	private static void createJsonDocumentsAndIngestIntovCore() {
		JSONDataWriter writer = new JSONDataWriter(
			ThreadPoolSize,
			NumThreadsForGenerationOrIngestion,
			NumDocumentsPerThreadOrBatchSizeForWrite,
			MongovCoreConnectionString);

		try {
			writer.generateDocumentsAndIngest();
		} catch (Exception e) {
			e.printStackTrace();
		}
	}
}