package io.github.yasaswinivardhireddy.headgate.jobs;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.nio.file.Path;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.List;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** Runs the jobs with a local Spark, on Iceberg tables in a directory. */
class JobsTest {

    @TempDir
    private static Path warehouse;
    private static SparkSession spark;

    @BeforeAll
    static void startSpark() {
        spark = SparkSession.builder().master("local[4]")
                .config("spark.ui.enabled", false).config("spark.sql.shuffle.partitions", 4)
                .config("spark.sql.warehouse.dir", warehouse.resolve("spark").toUri().toString())
                .config("spark.hadoop.fs.file.impl", "com.globalmentor.apache.hadoop.fs.BareLocalFileSystem")
                .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
                .config("spark.sql.catalog.lake", "org.apache.iceberg.spark.SparkCatalog")
                .config("spark.sql.catalog.lake.type", "hadoop")
                .config("spark.sql.catalog.lake.warehouse", warehouse.resolve("lake").toUri().toString()).getOrCreate();
        Generate.createTables(spark);
        sql("INSERT INTO lake.ads.campaigns VALUES (DATE '2026-12-24', 1, 10, 100, 1000), (DATE '2026-12-24', 2, 10, 500, 700), "
                + "(DATE '2026-12-24', 3, 11, 100, 1000)");
        sql("INSERT INTO lake.ads.impressions VALUES " + String.join(", ",
                impression("before", 1, "2026-12-23 23:50:00"), impression("a", 1, "2026-12-24 04:50:00"),
                impression("b", 1, "2026-12-24 05:10:00"), impression("c", 2, "2026-12-24 05:20:00"),
                impression("d", 2, "2026-12-24 05:30:00"), impression("late", 2, "2026-12-24 23:55:00")));
        sql("INSERT INTO lake.ads.clicks VALUES " + String.join(", ",
                click("1", "before", "2026-12-24 00:05:00"), // Belongs to the day before.
                click("2", "a", "2026-12-24 04:55:00"),
                click("3", "a", "2026-12-24 05:05:00"), // Again, in the next hour.
                click("4", "b", "2026-12-24 05:11:00"),
                click("5", "b", "2026-12-24 05:11:01"), // Again.
                click("6", "c", "2026-12-24 05:21:00"),
                click("7", "never", "2026-12-24 05:22:00"), // On nothing.
                click("8", "d", "2026-12-24 05:29:00"), // Before the ad was shown.
                click("9", "d", "2026-12-24 05:59:00"),
                click("10", "late", "2026-12-25 00:10:00"))); // Belongs to the day before.
    }

    @AfterAll
    static void stopSpark() {
        spark.stop();
    }

    @Test
    void turnsEventsIntoBills() {
        String impressions = snapshot("ads.impressions");
        String clicks = snapshot("ads.clicks");
        String campaigns = snapshot("ads.campaigns");
        StringBuilder validClicks = new StringBuilder();
        for (String hour : List.of("2026-12-24T00", "2026-12-24T04", "2026-12-24T05", "2026-12-25T00")) {
            String before = LocalDateTime.parse(hour + ":00").minusHours(1).toString().substring(0, 13);
            ValidClicks.run(spark, arguments("ads.valid_clicks", hour, "ads.clicks@" + clicks + "=" + before + "," + hour,
                    "ads.impressions@" + impressions + "=" + before + "," + hour));
            validClicks.append(validClicks.isEmpty() ? "" : ",").append(hour);
        }
        assertThat(sql("SELECT * FROM lake.ads.valid_clicks")).as("nobody sees a build before it is published").isEmpty();
        publish("ads.valid_clicks");
        assertThat(sql("SELECT click_id FROM lake.ads.valid_clicks ORDER BY CAST(click_id AS INT)")).extracting(row -> row.getString(0))
                .containsExactly("1", "2", "4", "6", "9", "10");

        CampaignDaily.run(spark, arguments("ads.campaign_daily", "2026-12-24", "ads.impressions@" + impressions + "=" + hours(),
                "ads.valid_clicks@" + snapshot("ads.valid_clicks") + "=" + validClicks, "ads.campaigns@" + campaigns + "=2026-12-24"));
        publish("ads.campaign_daily");
        assertThat(sql("SELECT campaign_id, impressions, clicks, cost_micros FROM lake.ads.campaign_daily ORDER BY 1"))
                .extracting(Row::mkString).containsExactly("122200", "2331500", "3000");

        BillingDaily.run(spark, arguments("ads.billing_daily", "2026-12-24", "ads.campaigns@" + campaigns + "=2026-12-24",
                "ads.campaign_daily@" + snapshot("ads.campaign_daily") + "=2026-12-24"));
        publish("ads.billing_daily");
        assertThat(sql("SELECT advertiser_id, clicks, amount_micros FROM lake.ads.billing_daily ORDER BY 1"))
                .as("campaign 2 costs 1500, but has a budget of 700").extracting(row -> row.mkString(" "))
                .containsExactly("10 5 900", "11 0 0");
    }

    @Test
    void readsTheSnapshotThatIsNamedAndNothingElse() {
        spark.sql("CREATE TABLE lake.ads.notes (day DATE, text STRING) USING iceberg PARTITIONED BY (day)");
        sql("INSERT INTO lake.ads.notes VALUES (DATE '2026-12-24', 'old'), (DATE '2026-12-25', 'other day')");
        String old = snapshot("ads.notes");
        sql("INSERT OVERWRITE lake.ads.notes VALUES (DATE '2026-12-24', 'new')");

        Build build = Build.of(spark, arguments("ads.copy", "2026-12-24", "ads.notes@" + old + "=2026-12-24"));
        build.open("ads.notes", "day");

        assertThat(sql("SELECT text FROM notes")).extracting(row -> row.getString(0)).containsExactly("old");
        assertThatThrownBy(() -> build.open("ads.secrets", "day")).hasMessage("Headgate did not name ads.secrets as an input of ads.copy.");
    }

    @Test
    void generatesTheSameEventsAgain() {
        // In a day of its own, because the other tests count.
        Generate.run(spark, "2026-11-01", 3, 20_000, 5);
        String count = "SELECT COUNT(*), COUNT(DISTINCT impression_id), SUM(XXHASH64(impression_id, event_time)) FROM lake.ads.%s "
                + "WHERE event_time < TIMESTAMP_NTZ '2026-11-02 00:00:00'";
        String impressions = sql(count.formatted("impressions")).get(0).toString();
        List<Row> clicks = sql(count.formatted("clicks"));
        Generate.run(spark, "2026-11-01", 3, 20_000, 5);

        assertThat(impressions).startsWith("[60000,60000,");
        assertThat(clicks.get(0).getLong(0)).isBetween(3000L, 3500L);
        assertThat(sql(count.formatted("impressions")).get(0)).hasToString(impressions);
        assertThat(sql(count.formatted("clicks"))).isEqualTo(clicks);
    }

    private static List<Row> sql(String sql) {
        return spark.sql(sql).collectAsList();
    }

    private static String impression(String id, int campaign, String time) {
        return "('%s', %d, 7, TIMESTAMP_NTZ '%s')".formatted(id, campaign, time);
    }

    private static String click(String id, String impression, String time) {
        return "('%s', '%s', TIMESTAMP_NTZ '%s')".formatted(id, impression, time);
    }

    private static String hours() {
        return IntStream.range(0, 24).mapToObj("2026-12-24T%02d"::formatted).collect(Collectors.joining(","));
    }

    private static String[] arguments(String output, String period, String... inputs) {
        List<String> arguments = new ArrayList<>(List.of("--output", output, "--period", period, "--token", output + period));
        for (String input : inputs) {
            arguments.addAll(List.of("--input", input));
        }
        return arguments.toArray(String[]::new);
    }

    private static String snapshot(String table) {
        return sql("SELECT snapshot_id FROM lake." + table + ".snapshots ORDER BY committed_at DESC LIMIT 1").get(0).get(0).toString();
    }

    /** What Headgate does when the checks have passed. */
    private static void publish(String table) {
        for (Row staged : sql("SELECT snapshot_id FROM lake." + table + ".snapshots WHERE summary['wap.id'] IS NOT NULL "
                + "ORDER BY committed_at")) {
            sql("CALL lake.system.cherrypick_snapshot('" + table + "', " + staged.get(0) + ")");
        }
    }
}