package io.github.yasaswinivardhireddy.headgate.jobs;

import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.StringJoiner;
import java.util.TreeMap;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;

/**
 * What every job shares. It reads each input period from the snapshot that Headgate names, so its result can be repeated,
 * and it writes one period into a snapshot that nobody sees before Headgate publishes it.
 */
public final class Build {

    private static final DateTimeFormatter HOUR = DateTimeFormatter.ofPattern("uuuu-MM-dd'T'HH");
    private static final DateTimeFormatter SQL = DateTimeFormatter.ofPattern("uuuu-MM-dd HH:mm:ss");

    private final SparkSession spark;
    private final String output;
    private final String period;
    private final String token;
    private final Map<String, Map<String, List<String>>> inputs = new TreeMap<>(); // By dataset, then by snapshot.

    private Build(SparkSession spark, String[] arguments) {
        this.spark = spark;
        Map<String, String> single = new TreeMap<>();
        for (int i = 0; i + 1 < arguments.length; i += 2) {
            if (arguments[i].equals("--input")) {
                String[] parts = arguments[i + 1].split("[@=]"); // ads.clicks@123=2026-12-24T05,2026-12-24T06
                inputs.computeIfAbsent(parts[0], dataset -> new TreeMap<>()).put(parts[1], List.of(parts[2].split(",")));
            } else {
                single.put(arguments[i], arguments[i + 1]);
            }
        }
        output = single.get("--output");
        period = single.get("--period");
        token = single.get("--token");
        if (output == null || period == null || token == null) {
            throw new IllegalArgumentException("Headgate starts jobs with --output, --period, --token and --input.");
        }
    }

    public static Build of(SparkSession spark, String[] arguments) {
        return new Build(spark, arguments);
    }

    /** The first moment of the period, for SQL. */
    public String start() {
        return start(period).format(SQL);
    }

    /** The first moment after the period, for SQL. */
    public String end() {
        return end(period).format(SQL);
    }

    /** The input under its name without the database, so {@code ads.clicks} becomes the view {@code clicks}. */
    public void open(String dataset, String timeColumn) {
        if (!inputs.containsKey(dataset)) {
            throw new IllegalArgumentException("Headgate did not name " + dataset + " as an input of " + output + ".");
        }
        StringJoiner sql = new StringJoiner(" UNION ALL ");
        inputs.get(dataset).forEach((snapshot, periods) -> {
            List<String> filters = new ArrayList<>();
            for (String each : periods) {
                filters.add(each.length() == 10 ? "%s = DATE '%s'".formatted(timeColumn, each)
                        : "%1$s >= TIMESTAMP_NTZ '%2$s' AND %1$s < TIMESTAMP_NTZ '%3$s'".formatted(timeColumn, start(each).format(SQL),
                                end(each).format(SQL)));
            }
            sql.add("SELECT * FROM lake.%s VERSION AS OF %d WHERE (%s)".formatted(dataset, Long.parseLong(snapshot),
                    String.join(") OR (", filters)));
        });
        spark.sql(sql.toString()).createOrReplaceTempView(dataset.substring(dataset.indexOf('.') + 1));
    }

    /** Replaces the period with the rows, in a snapshot that carries the token. */
    public void write(Dataset<Row> rows, String columns, String partitioning) {
        spark.sql("CREATE TABLE IF NOT EXISTS lake.%s (%s) USING iceberg PARTITIONED BY (%s) TBLPROPERTIES ('write.wap.enabled' = 'true')"
                .formatted(output, columns, partitioning));
        spark.conf().set("spark.wap.id", token);
        try {
            rows.writeTo("lake." + output).overwritePartitions();
        } catch (org.apache.spark.sql.catalyst.analysis.NoSuchTableException e) {
            throw new IllegalStateException(e);
        }
    }

    private static LocalDateTime start(String period) {
        return period.length() == 10 ? LocalDateTime.parse(period + "T00", HOUR) : LocalDateTime.parse(period, HOUR);
    }

    private static LocalDateTime end(String period) {
        return period.length() == 10 ? start(period).plusDays(1) : start(period).plusHours(1);
    }
}
