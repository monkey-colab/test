import java.net.http.*;
import java.net.*;
import java.io.*;
import java.util.*;
import java.util.zip.GZIPInputStream;
import org.json.*;

/**
 * Minimal Snowflake SQL API v2 Java client
 * Supports async execution, partitioned results, gzip decompression,
 * and maps rows to column names.
 */
public class SnowflakeSqlApiV2Client {

    private static final String ACCOUNT_URL = "https://<account>.snowflakecomputing.com";
    private static final String TOKEN = "<YOUR_BEARER_TOKEN>";
    private static final String SQL = "SELECT * FROM MY_DB.MY_SCHEMA.MY_TABLE";

    public static void main(String[] args) throws Exception {
        List<Map<String, Object>> rows = runQueryAndCollectAll(SQL);
        System.out.println("Total rows: " + rows.size());
        rows.forEach(System.out::println);
    }

    /**
     * Runs the SQL query and returns all rows as maps (columnName -> value).
     */
    public static List<Map<String, Object>> runQueryAndCollectAll(String sql) throws Exception {
        HttpClient client = HttpClient.newBuilder().build();

        JSONObject body = new JSONObject()
            .put("statement", sql)
            .put("resultSetMetaData", new JSONObject().put("format", "jsonv2"))
            .put("timeout", 60);

        HttpRequest req = HttpRequest.newBuilder()
                .uri(URI.create(ACCOUNT_URL + "/api/v2/statements"))
                .header("Authorization", "Bearer " + TOKEN)
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(body.toString()))
                .build();

        HttpResponse<String> resp = client.send(req, HttpResponse.BodyHandlers.ofString());
        int statusCode = resp.statusCode();
        JSONObject json = new JSONObject(resp.body());
        String handle = json.optString("statementHandle", null);

        if (statusCode == 202) {
            // Asynchronous execution, must poll until complete
            json = waitForCompletion(client, handle);
        } else if (statusCode != 200) {
            throw new RuntimeException("Query failed: " + json.toString(2));
        }

        return fetchAllPartitions(client, handle, json);
    }

    /**
     * Polls until the statement completes and returns the final result metadata + first partition.
     */
    private static JSONObject waitForCompletion(HttpClient client, String handle)
            throws IOException, InterruptedException {
        while (true) {
            HttpRequest poll = HttpRequest.newBuilder()
                    .uri(URI.create(ACCOUNT_URL + "/api/v2/statements/" + handle))
                    .header("Authorization", "Bearer " + TOKEN)
                    .header("Accept", "application/json")
                    .GET()
                    .build();

            HttpResponse<String> resp = client.send(poll, HttpResponse.BodyHandlers.ofString());
            JSONObject json = new JSONObject(resp.body());

            if (resp.statusCode() == 200) {
                return json;
            } else if (resp.statusCode() >= 400) {
                throw new RuntimeException("Query failed: " + json.toString(2));
            }

            Thread.sleep(1000);
        }
    }

    /**
     * Fetches all result partitions and maps rows to column names.
     */
    private static List<Map<String, Object>> fetchAllPartitions(
            HttpClient client, String handle, JSONObject firstResponse) throws Exception {

        List<Map<String, Object>> allRows = new ArrayList<>();

        // Extract column metadata
        JSONArray columns = firstResponse
                .getJSONObject("resultSetMetaData")
                .getJSONArray("rowType");

        // Collect data from first partition
        collectPartitionRows(allRows, columns, firstResponse.optJSONArray("data"));

        // Determine how many partitions exist
        JSONArray partitionInfo = firstResponse
                .getJSONObject("resultSetMetaData")
                .optJSONArray("partitionInfo");

        int totalPartitions = (partitionInfo != null) ? partitionInfo.length() : 1;

        // Fetch remaining partitions if needed
        for (int partition = 1; partition < totalPartitions; partition++) {
            String url = ACCOUNT_URL + "/api/v2/statements/" + handle + "?partition=" + partition;
            HttpRequest req = HttpRequest.newBuilder()
                    .uri(URI.create(url))
                    .header("Authorization", "Bearer " + TOKEN)
                    .header("Accept", "application/json")
                    .GET()
                    .build();

            HttpResponse<InputStream> resp = client.send(req, HttpResponse.BodyHandlers.ofInputStream());
            InputStream input = resp.body();

            if ("gzip".equalsIgnoreCase(resp.headers().firstValue("Content-Encoding").orElse(""))) {
                input = new GZIPInputStream(input);
            }

            String decompressed = new String(input.readAllBytes());
            JSONObject json = new JSONObject(decompressed);

            collectPartitionRows(allRows, columns, json.optJSONArray("data"));
        }

        return allRows;
    }

    /**
     * Maps partition rows to column names and appends them to the list.
     */
    private static void collectPartitionRows(List<Map<String, Object>> allRows, JSONArray columns, JSONArray data) {
        if (data == null) return;

        for (int i = 0; i < data.length(); i++) {
            JSONArray row = data.getJSONArray(i);
            Map<String, Object> rowMap = new LinkedHashMap<>();

            for (int c = 0; c < columns.length(); c++) {
                String colName = columns.getJSONObject(c).getString("name");
                Object value = row.isNull(c) ? null : row.get(c);
                rowMap.put(colName, value);
            }
            allRows.add(rowMap);
        }
    }
}
