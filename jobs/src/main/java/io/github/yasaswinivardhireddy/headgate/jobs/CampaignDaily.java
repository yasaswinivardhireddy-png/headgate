package io.github.yasaswinivardhireddy.headgate.jobs;

import org.apache.spark.sql.SparkSession;

/**
 * Impressions, clicks and cost of every campaign on one day. A click belongs to the day of its impression, so the first hour
 * of the next day is needed too.
 */
public final class CampaignDaily {

    private CampaignDaily() {
    }

    public static void main(String[] args) {
        try (SparkSession spark = SparkSession.builder().getOrCreate()) {
            run(spark, args);
        }
    }

    static void run(SparkSession spark, String[] args) {
        Build build = Build.of(spark, args);
        build.open("ads.impressions", "event_time");
        build.open("ads.valid_clicks", "event_time");
        build.open("ads.campaigns", "day");
        build.write(spark.sql("""
                SELECT c.day, c.campaign_id, c.advertiser_id, COALESCE(i.impressions, 0) AS impressions,
                       COALESCE(v.clicks, 0) AS clicks, COALESCE(v.clicks, 0) * c.click_price_micros AS cost_micros
                FROM campaigns c
                LEFT JOIN (SELECT campaign_id, COUNT(*) AS impressions FROM impressions GROUP BY campaign_id) i
                       ON i.campaign_id = c.campaign_id
                LEFT JOIN (SELECT campaign_id, COUNT(*) AS clicks FROM valid_clicks
                           WHERE impression_time >= TIMESTAMP_NTZ '%s' AND impression_time < TIMESTAMP_NTZ '%s'
                           GROUP BY campaign_id) v ON v.campaign_id = c.campaign_id""".formatted(build.start(), build.end())),
                "day DATE, campaign_id INT, advertiser_id INT, impressions BIGINT, clicks BIGINT, cost_micros BIGINT", "day");
    }
}