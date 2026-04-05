package com.vcore.datagenerator;

import org.apache.poi.ss.usermodel.*;
import org.apache.poi.openxml4j.exceptions.InvalidFormatException;

import java.io.*;
import java.nio.file.*;
import java.time.*;
import java.time.format.DateTimeFormatter;
import java.util.*;
import java.text.DecimalFormat;

import org.bson.Document;

/**
 * Simple generator that reads a schema from an Excel file or a CSV and emits JSON documents.
 *
 * - If the schema is an Excel file: columns are (name, type, format) per row (existing behaviour).
 * - If the schema is a CSV file:
 *     * first row is treated as field names (header)
 *     * second row (if present) is treated as sample value(s) for each header; those sample values
 *       are used to produce the JSON (strings that contain '|' are treated as a small enum pool).
 *
 * This class avoids any logger dependencies.
 */
public class JsonDocumentGenerator {
    private static final Path DEFAULT_SCHEMA = Paths.get("C:", "Users", "abramees", "OneDrive - Microsoft",
            "Desktop", "Mongo Business", "Customer Engagements", "KBank", "sample", "schema.xlsx");

    private static final DateTimeFormatter ISO_DATE = DateTimeFormatter.ISO_LOCAL_DATE;
    private static Random rnd = new Random();
    private static int NUM_GUIDS = 50000;

        public static class FieldSpec {
        String name;
        String type;      // optional (int,long,double,boolean,uuid,date,enum,string)
        String format;    // optional format (date pattern or extra hint)
        String[] enumVals; // if enum type or sample contains '|'
        String sample;    // optional sample value (from CSV second row) - prefer this when present
    }

    public static String pickGuid() {
        //return PREGENERATED_GUIDS.get(rnd.nextInt(PREGENERATED_GUIDS.size()));

        // Create a deterministic UUID from the integer value
        // We use the integer for the most significant bits and a constant for least significant
        long mostSigBits = (long) (rnd.nextInt(NUM_GUIDS) << 32);
        long leastSigBits = 0L;
        
        UUID uuid = new UUID(mostSigBits, leastSigBits);
        return uuid.toString().toLowerCase();
    }

    public static int getNumGUIDS() {
        return NUM_GUIDS;
    }

    /**
     * Read schema from either an Excel file or a CSV. CSV semantics:
     *   - first row: headers (field names)
     *   - second row: sample values (optional) used as the actual values for generated JSON;
     *                 values containing '|' are treated as enum choices.
     */
    public List<FieldSpec> readSchema(Path schemaPath) throws IOException, InvalidFormatException {
        if (schemaPath == null) schemaPath = DEFAULT_SCHEMA;
        if (!Files.exists(schemaPath)) {
            throw new FileNotFoundException("Schema file not found: " + schemaPath);
        }

        String lower = schemaPath.getFileName().toString().toLowerCase(Locale.ROOT);
        if (lower.endsWith(".csv")) {
            return readSchemaFromCsv(schemaPath);
        } else {
            return readSchemaFromExcel(schemaPath);
        }
    }

    private List<FieldSpec> readSchemaFromCsv(Path csvPath) throws IOException {
        List<String[]> rows = new ArrayList<>();
        try (BufferedReader r = Files.newBufferedReader(csvPath)) {
            String line;
            while ((line = r.readLine()) != null) {
                // simple split on comma, supports empty fields; does not support quoted commas
                String[] parts = line.split(",", -1);
                rows.add(parts);
            }
        }

        if (rows.isEmpty()) return Collections.emptyList();

        String[] headers = rows.get(0);
        String[] samples = rows.size() > 1 ? rows.get(1) : new String[0];

        List<FieldSpec> specs = new ArrayList<>(headers.length);
        for (int i = 0; i < headers.length; i++) {
            String name = headers[i] != null ? headers[i].trim() : "";
            if (name.isEmpty()) continue;
            FieldSpec fs = new FieldSpec();
            fs.name = name;
            fs.sample = i < samples.length ? (samples[i] != null ? samples[i].trim() : null) : null;
            // infer type if sample is present
            if (fs.sample != null && !fs.sample.isEmpty()) {
                if (fs.sample.contains("|")) {
                    fs.type = "enum";
                    fs.enumVals = Arrays.stream(fs.sample.split("\\|"))
                                        .map(String::trim).filter(s -> !s.isEmpty()).toArray(String[]::new);
                } else if (fs.sample.equalsIgnoreCase("true") || fs.sample.equalsIgnoreCase("false")) {
                    fs.type = "boolean";
                } else if (fs.sample.matches("^-?\\d+$")) {
                    fs.type = "long";
                } else if (fs.sample.matches("^-?\\d+\\.\\d+$")) {
                    fs.type = "double";
                } else if (fs.sample.matches("^\\d{4}-\\d{2}-\\d{2}$") || fs.sample.matches("^\\d{2}/\\d{2}/\\d{4}$")) {
                    // treat clearly date-like samples as date hints
                    fs.type = "date";
                } else {
                    fs.type = "string";
                }
            } else {
                // default to string when no sample provided
                fs.type = "string";
            }
            specs.add(fs);
        }
        return specs;
    }

    private List<FieldSpec> readSchemaFromExcel(Path excelPath) throws IOException, InvalidFormatException {
        try (InputStream in = Files.newInputStream(excelPath);
             Workbook wb = WorkbookFactory.create(in)) {

            Sheet sheet = wb.getSheetAt(0);
            List<FieldSpec> specs = new ArrayList<>();
            boolean firstRowIsHeader = true;

            for (Row row : sheet) {
                if (row.getRowNum() == 0 && firstRowIsHeader) {
                    Cell c0 = row.getCell(0);
                    String v0 = c0 != null ? getCellString(c0).toLowerCase(Locale.ROOT) : "";
                    if (v0.contains("field") || v0.contains("name")) {
                        continue; // skip header
                    }
                }
                Cell nameCell = row.getCell(0);
                if (nameCell == null) continue;
                String name = getCellString(nameCell).trim();
                if (name.isEmpty()) continue;
                FieldSpec fs = new FieldSpec();
                fs.name = name;
                fs.type = "string";
                Cell typeCell = row.getCell(1);
                if (typeCell != null) {
                    String t = getCellString(typeCell).trim().toLowerCase(Locale.ROOT);
                    if (!t.isEmpty()) fs.type = t;
                }
                Cell fmt = row.getCell(2);
                if (fmt != null) {
                    String f = getCellString(fmt).trim();
                    if (!f.isEmpty()) fs.format = f;
                    if ("enum".equals(fs.type) && fs.format != null) {
                        fs.enumVals = fs.format.split("\\|");
                    } else if ("enum".equals(fs.type) && (fmt == null || getCellString(fmt).trim().isEmpty())) {
                        fs.enumVals = new String[0];
                    }
                }
                specs.add(fs);
            }
            return specs;
        }
    }

    private static String getCellString(Cell c) {
        if (c == null) return "";
        switch (c.getCellType()) {
            case STRING: return c.getStringCellValue();
            case NUMERIC:
                if (DateUtil.isCellDateFormatted(c)) {
                    return c.getLocalDateTimeCellValue().toLocalDate().toString();
                } else {
                    double d = c.getNumericCellValue();
                    long l = (long) d;
                    if (d == l) return Long.toString(l);
                    return Double.toString(d);
                }
            case BOOLEAN: return Boolean.toString(c.getBooleanCellValue());
            case FORMULA:
                try { return c.getStringCellValue(); } catch (Exception e) { return Double.toString(c.getNumericCellValue()); }
            default: return "";
        }
    }

    /**
     * Generate a single BSON Document from the provided field specs.
     * Returns an org.bson.Document with typed values when possible.
     */
    public Document getJsonDocument(List<FieldSpec> specs) throws IOException {
        Document doc = new Document();
        for (FieldSpec fs : specs) {
            Object val = generateValue(fs);
            if (val == null) {
                doc.put(fs.name, null);
            } else if (val instanceof Integer || val instanceof Long || val instanceof Double || val instanceof Boolean) {
                doc.put(fs.name, val);
            } else {
                // keep other values as strings (dates, uuids, enums, etc.)
                doc.put(fs.name, val.toString());
            }
        }
        return doc;
    }

    private Object generateValue(FieldSpec fs) {
        // Special-case: always generate a different key value
        if ("key".equalsIgnoreCase(fs.name)) {
            // if sample looks numeric, produce numeric key; otherwise pick from pregenerated GUIDs
            if (fs.sample != null && fs.sample.matches("^-?\\d+$")) {
                int digits = Math.max(1, fs.sample.replaceAll("^-", "").length());
                long min = (long) Math.pow(10, Math.max(0, digits - 1));
                long max = (long) Math.pow(10, digits) - 1;
                long v = min + (Math.abs(rnd.nextLong()) % (max - min + 1));
                return v;
            } else {
                return pickGuid();
            }
        }

        // If a sample value was provided in the CSV second row, prefer it as a hint,
        // but generate a random value of the same format/type (not the literal sample).
        if (fs.sample != null && !fs.sample.isEmpty()) {
            String s = fs.sample;
            // enum pool - random choice each call
            if (s.contains("|")) {
                String[] choices = Arrays.stream(s.split("\\|")).map(String::trim).filter(x -> !x.isEmpty()).toArray(String[]::new);
                if (choices.length == 0) return "";
                return choices[rnd.nextInt(choices.length)];
            }
            // boolean sample -> random boolean (keeps boolean type)
            if (s.equalsIgnoreCase("true") || s.equalsIgnoreCase("false")) {
                return rnd.nextBoolean();
            }
            // integer sample -> random integer with same digit count
            if (s.matches("^-?\\d+$")) {
                boolean negative = s.startsWith("-");
                String digitsOnly = s.replaceAll("^-", "");
                int digits = Math.max(1, digitsOnly.length());
                long min = (long) Math.pow(10, Math.max(0, digits - 1));
                long max = (long) Math.pow(10, digits) - 1;
                long v = min + (Math.abs(rnd.nextLong()) % (max - min + 1));
                if (negative) v = -v;
                if (digits <= 9) return (int) v;
                return v;
            }
            // double sample -> random double with same number of fraction digits
            if (s.matches("^-?\\d+\\.\\d+$")) {
                boolean negative = s.startsWith("-");
                String[] parts = s.replaceAll("^-", "").split("\\.", 2);
                int fracDigits = parts.length > 1 ? parts[1].length() : 2;
                double base = rnd.nextDouble() * 10000.0;
                StringBuilder pattern = new StringBuilder("#0");
                if (fracDigits > 0) {
                    pattern.append(".");
                    for (int i = 0; i < fracDigits; i++) pattern.append("0");
                }
                DecimalFormat df = new DecimalFormat(pattern.toString());
                double rounded = Double.parseDouble(df.format(base));
                return negative ? -rounded : rounded;
            }
            // date-like samples -> generate random date and format similarly
            if (s.matches("^\\d{4}-\\d{2}-\\d{2}$")) {
                LocalDate d = LocalDate.now().minusDays(rnd.nextInt(3650));
                return d.format(ISO_DATE);
            }
            if (s.matches("^\\d{2}/\\d{2}/\\d{4}$")) {
                LocalDate d = LocalDate.now().minusDays(rnd.nextInt(3650));
                DateTimeFormatter fmt = DateTimeFormatter.ofPattern("MM/dd/yyyy");
                return d.format(fmt);
            }
            // UUID-like literal sample -> pick from pregenerated GUIDs
            if (s.matches("^[0-9a-fA-F\\-]{8,36}$") && s.contains("-")) {
                return pickGuid();
            }

            // fallback: return a different random string each call but preserve length
            int len = Math.max(4, s.length());
            return randomAlpha(len);
        }

        // otherwise, use the type/format hints (Excel or inferred type) to generate a value
        String t = fs.type == null ? "string" : fs.type.toLowerCase(Locale.ROOT);
        switch (t) {
            case "int":
            case "integer":
                return rnd.nextInt(100000);
            case "long":
                return Math.abs(rnd.nextLong());
            case "double":
            case "decimal":
                return rnd.nextDouble() * 10000.0;
            case "boolean":
            case "bool":
                return rnd.nextBoolean();
            case "uuid":
                return pickGuid();
            case "date":
                LocalDate d = LocalDate.now().minusDays(rnd.nextInt(3650));
                if (fs.format != null && !fs.format.isEmpty() && !"iso".equalsIgnoreCase(fs.format)) {
                    try {
                        DateTimeFormatter f = DateTimeFormatter.ofPattern(fs.format);
                        return d.format(f);
                    } catch (Exception e) {
                        return d.format(ISO_DATE);
                    }
                }
                return d.format(ISO_DATE);
            case "enum":
                if (fs.enumVals != null && fs.enumVals.length > 0) {
                    return fs.enumVals[rnd.nextInt(fs.enumVals.length)];
                }
                return "";
            case "string":
            default:
                if (fs.format != null) {
                    String fmt = fs.format.toLowerCase(Locale.ROOT);
                    if (fmt.contains("email")) {
                        return randomAlpha(6) + "@" + (fmt.contains("@") ? fmt.split("@",2)[1] : "example.com");
                    } else if (fmt.contains("phone")) {
                        return String.format("0%d", 100000000 + rnd.nextInt(900000000));
                    } else if (fmt.contains("id")) {
                        return String.valueOf(Math.abs(rnd.nextLong() % 1000000000L));
                    } else if (fmt.contains("name")) {
                        return capitalize(randomAlpha(6)) + " " + capitalize(randomAlpha(6));
                    }
                }
                return randomAlpha(10);
        }
    }

    private String randomAlpha(int len) {
        StringBuilder b = new StringBuilder(len);
        for (int i = 0; i < len; i++) {
            char c = (char) ('a' + rnd.nextInt(26));
            b.append(c);
        }
        return b.toString();
    }

    private String capitalize(String s) {
        if (s == null || s.isEmpty()) return s;
        return Character.toUpperCase(s.charAt(0)) + s.substring(1);
    }
}