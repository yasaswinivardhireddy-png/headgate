package io.github.yasaswinivardhireddy.headgate.jobs;

import java.util.List;
import org.apache.spark.sql.SparkSession;

/**
 * Stands in for the systems that serve ads: writes impressions, clicks and campaigns. The same arguments always give the same
 * data. One click in ten is repeated, and one in twenty is on an ad that was never shown.
 *
 * <pre>Generate 2026-12-20 50 100000 2</pre> writes 50 hours with 100,000 impressions each, 2 percent of them with a click.
 */
public final class Generate {

    private static final int CAMPAIGNS = 2_000;

    private Generate() {
    }

    public static void main(String[] args) {
        try (SparkSession spark = SparkSession.builder().getOrCreate()) {
            run(spark, args[0], Integer.parseInt(args[1]), Long.parseLong(args[2]), Integer.parseInt(args[3]));
        }
    }

    static void run(SparkSession spark, String firstDay, int hours, long impressionsPerHour, int clickPercent) {
        createTables(spark);
        spark.range(hours * impressionsPerHour).createOrReplaceTempView("numbers");
        // Every hash with its own number at the end gives independent random values between 0 and 9999.
        spark.sql("""
                SELECT id, CONCAT('i', id) AS impression_id, CAST(PMOD(XXHASH64(id, 1), %d) AS INT) AS campaign_id,
                       PMOD(XXHASH64(id, 2), 1000000) AS user_id,
                       TIMESTAMP_NTZ '%s 00:00:00' + MAKE_INTERVAL(0, 0, 0, 0, CAST(id DIV %d AS INT), 0,
                           CAST(PMOD(XXHASH64(id, 3), 3600000) / 1000 AS DECIMAL(8, 3))) AS event_time
                FROM numbers""".formatted(CAMPAIGNS, firstDay, impressionsPerHour)).createOrReplaceTempView("shown");
        spark.sql("INSERT OVERWRITE lake.ads.impressions SELECT impression_id, campaign_id, user_id, event_time FROM shown");
        spark.sql("""
                INSERT OVERWRITE lake.ads.clicks SELECT click_id, impression_id, event_time FROM (
                    SELECT CONCAT('c', id, '-', nth) AS click_id,
                           IF(PMOD(XXHASH64(id, 5), 20) = 0, CONCAT('fake', id), impression_id) AS impression_id,
                           event_time + MAKE_INTERVAL(0, 0, 0, 0, 0, 0,
                               CAST(PMOD(XXHASH64(id, nth, 6), 1500000) / 1000 AS DECIMAL(8, 3))) AS event_time
                    FROM shown LATERAL VIEW EXPLODE(IF(PMOD(XXHASH64(id, 7), 10) = 0, ARRAY(1, 2), ARRAY(1))) AS nth
                    WHERE PMOD(XXHASH64(id, 4), 100) < %d)
                WHERE event_time < TIMESTAMP_NTZ '%s 00:00:00' + INTERVAL '%d' HOUR""".formatted(clickPercent, firstDay, hours));
        spark.sql("""
                INSERT OVERWRITE lake.ads.campaigns
                SELECT DATE_ADD(DATE '%s', CAST(d.id AS INT)), CAST(c.id AS INT), CAST(c.id DIV 10 AS INT),
                       10000 + PMOD(XXHASH64(c.id, 8), 90000), 1000000 + PMOD(XXHASH64(c.id, 9), 5000000)
                FROM RANGE(%d) c CROSS JOIN RANGE(%d) d""".formatted(firstDay, CAMPAIGNS, (hours + 23) / 24));
    }

    static void createTables(SparkSession spark) {
        List.of("impressions (impression_id STRING, campaign_id INT, user_id BIGINT, event_time TIMESTAMP_NTZ) USING iceberg "
                        + "PARTITIONED BY (hours(event_time))",
                "clicks (click_id STRING, impression_id STRING, event_time TIMESTAMP_NTZ) USING iceberg PARTITIONED BY (hours(event_time))",
                "campaigns (day DATE, campaign_id INT, advertiser_id INT, click_price_micros BIGINT, daily_budget_micros BIGINT) "
                        + "USING iceberg PARTITIONED BY (day)")
                .forEach(table -> spark.sql("CREATE TABLE IF NOT EXISTS lake.ads." + table));
        spark.conf().set("spark.sql.sources.partitionOverwriteMode", "dynamic");
    }
}