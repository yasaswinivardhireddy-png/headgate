package io.github.yasaswinivardhireddy.headgate.jobs;

import org.apache.spark.sql.SparkSession;

/** What every advertiser owes for one day. A campaign never costs more than its budget. */
public final class BillingDaily {

    private BillingDaily() {
    }

    public static void main(String[] args) {
        try (SparkSession spark = SparkSession.builder().getOrCreate()) {
            run(spark, args);
        }
    }

    static void run(SparkSession spark, String[] args) {
        Build build = Build.of(spark, args);
        build.open("ads.campaign_daily", "day");
        build.open("ads.campaigns", "day");
        build.write(spark.sql("""
                SELECT d.day, d.advertiser_id, SUM(d.clicks) AS clicks, SUM(LEAST(d.cost_micros, c.daily_budget_micros)) AS amount_micros
                FROM campaign_daily d JOIN campaigns c ON c.campaign_id = d.campaign_id AND c.day = d.day
                GROUP BY d.day, d.advertiser_id"""),
                "day DATE, advertiser_id INT, clicks BIGINT, amount_micros BIGINT", "day");
    }
}