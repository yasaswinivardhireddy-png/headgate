package io.github.yasaswinivardhireddy.headgate.jobs;

import org.apache.spark.sql.SparkSession;

/**
 * One hour of clicks that count: the first click on every impression, at most an hour after it. Repeated clicks, and clicks
 * on ads that were never shown, are left out. Needs the hour before as well, of clicks and of impressions.
 */
public final class ValidClicks {

    private ValidClicks() {
    }

    public static void main(String[] args) {
        try (SparkSession spark = SparkSession.builder().getOrCreate()) {
            run(spark, args);
        }
    }

    static void run(SparkSession spark, String[] args) {
        Build build = Build.of(spark, args);
        build.open("ads.clicks", "event_time");
        build.open("ads.impressions", "event_time");
        build.write(spark.sql("""
                SELECT click_id, impression_id, campaign_id, impression_time, event_time FROM (
                    SELECT c.click_id, c.impression_id, i.campaign_id, i.event_time AS impression_time, c.event_time,
                           ROW_NUMBER() OVER (PARTITION BY c.impression_id ORDER BY c.event_time, c.click_id) AS nth
                    FROM clicks c JOIN impressions i ON c.impression_id = i.impression_id
                    WHERE c.event_time >= i.event_time AND c.event_time < i.event_time + INTERVAL 1 HOUR)
                WHERE nth = 1 AND event_time >= TIMESTAMP_NTZ '%s'""".formatted(build.start())),
                "click_id STRING, impression_id STRING, campaign_id INT, impression_time TIMESTAMP_NTZ, event_time TIMESTAMP_NTZ",
                "hours(event_time)");
    }
}