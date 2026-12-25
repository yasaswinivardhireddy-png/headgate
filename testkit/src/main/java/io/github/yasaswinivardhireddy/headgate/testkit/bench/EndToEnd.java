package io.github.yasaswinivardhireddy.headgate.testkit.bench;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.yasaswinivardhireddy.headgate.model.PartitionId;
import io.github.yasaswinivardhireddy.headgate.model.Period;
import io.github.yasaswinivardhireddy.headgate.testkit.aws.AwsApi.Faults;
import io.github.yasaswinivardhireddy.headgate.testkit.aws.ContainerEngine;
import io.github.yasaswinivardhireddy.headgate.testkit.aws.LocalAws;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Predicate;

/**
 * The whole way from ad events to bills with real engines: Spark in the image of EMR Serverless, and Trino for Athena. Every
 * bill is compared with a query over the raw events. Then an hour is corrected, and another one is delivered twice.
 *
 * <pre>java -cp ... EndToEnd service/target/headgate.jar testkit/target/native jobs/target/headgate-jobs.jar examples
 * results/end-to-end.json</pre>
 */
public final class EndToEnd {

    private static final String JOBS = "io.github.yasaswinivardhireddy.headgate.jobs.";
    private static final String DAY = "2026-12-20";
    private static final PartitionId BILLS = PartitionId.parse("ads.billing_daily/" + DAY);
    private static final int HOURS = 25; // Clicks may come an hour later, so the first hour of the next day is needed.
    private static final int IMPRESSIONS_PER_HOUR = 200_000;

    /** The same as the three jobs, straight from the raw events, written in another way. */
    private static final String EXPECTED = """
            WITH valid AS (
                SELECT i.campaign_id, c.impression_id
                FROM ads.clicks c JOIN ads.impressions i ON c.impression_id = i.impression_id
                WHERE c.event_time >= i.event_time AND c.event_time < i.event_time + INTERVAL '1' HOUR
                  AND i.event_time >= TIMESTAMP '%1$s 00:00:00' AND i.event_time < TIMESTAMP '%1$s 00:00:00' + INTERVAL '1' DAY
                GROUP BY i.campaign_id, c.impression_id),
            costs AS (
                SELECT p.campaign_id, p.advertiser_id, COUNT(v.impression_id) AS clicks,
                       LEAST(COUNT(v.impression_id) * p.click_price_micros, p.daily_budget_micros) AS amount
                FROM ads.campaigns p LEFT JOIN valid v ON v.campaign_id = p.campaign_id WHERE p.day = DATE '%1$s'
                GROUP BY p.campaign_id, p.advertiser_id, p.click_price_micros, p.daily_budget_micros)
            SELECT advertiser_id, SUM(clicks), SUM(amount) FROM costs GROUP BY advertiser_id ORDER BY advertiser_id""".formatted(DAY);
    private static final String ACTUAL = "SELECT advertiser_id, clicks, amount_micros FROM ads.billing_daily WHERE day = DATE '" + DAY
            + "' ORDER BY advertiser_id";

    private final LocalAws aws;
    private final ContainerEngine engine;
    private final Cluster cluster;

    private EndToEnd(LocalAws aws, ContainerEngine engine, Cluster cluster) {
        this.aws = aws;
        this.engine = engine;
        this.cluster = cluster;
    }

    public static void main(String[] args) {
        try {
            Path logs = Files.createDirectories(Path.of("target/end-to-end-logs"));
            try (ContainerEngine engine = new ContainerEngine(Path.of(args[2]), logs);
                    LocalAws aws = new LocalAws(Path.of(args[1]).toAbsolutePath(), "localhost", tables -> engine, Faults.NONE)) {
                engine.start(aws.catalogProperties(), aws.warehouse());
                Map<String, String> environment = new HashMap<>(aws.environment());
                environment.put("SPRING_APPLICATION_JSON", new ObjectMapper().writeValueAsString(Map.of("headgate",
                        Map.of("max-vcpu", 40, "catalog", aws.catalogProperties()))));
                try (Cluster cluster = new Cluster(Path.of(args[0]).toAbsolutePath(), 2, environment, logs)) {
                    String json = new ObjectMapper().writerWithDefaultPrettyPrinter()
                            .writeValueAsString(new EndToEnd(aws, engine, cluster).run(Path.of(args[3])));
                    System.out.println(json);
                    Files.createDirectories(Path.of(args[4]).toAbsolutePath().getParent());
                    Files.writeString(Path.of(args[4]), json + "\n");
                }
            }
            System.exit(0);
        } catch (Exception | AssertionError e) {
            e.printStackTrace();
            System.exit(1);
        }
    }

    private Map<String, Object> run(Path examples) throws Exception {
        Map<String, Object> result = new LinkedHashMap<>();
        engine.spark(JOBS + "Generate", DAY, Integer.toString(HOURS), Integer.toString(IMPRESSIONS_PER_HOUR), "2");
        long started = System.nanoTime();
        for (String name : List.of("ads.impressions", "ads.clicks", "ads.campaigns", "ads.valid_clicks", "ads.campaign_daily",
                "ads.billing_daily")) {
            cluster.define(name, Files.readString(examples.resolve(name + ".json")));
        }
        Period first = Period.parse(DAY + "T00");
        for (Period hour : first.to(first.plus(HOURS - 1)).toList()) {
            cluster.arrived(new PartitionId("ads.impressions", hour));
            cluster.arrived(new PartitionId("ads.clicks", hour));
        }
        cluster.arrived(PartitionId.parse("ads.campaigns/" + DAY));

        await(BILLS, partition -> partition.get("version").asInt() == 1);
        result.put("impressions", engine.query("SELECT COUNT(*) FROM ads.impressions").get(0));
        result.put("clicks", engine.query("SELECT COUNT(*) FROM ads.clicks").get(0));
        result.put("jobs", aws.api().jobs().size());
        result.put("minutes", Duration.ofNanos(System.nanoTime() - started).toMinutes());
        List<List<String>> bills = compare(result, "advertisers_billed");

        // A correction: some clicks of one hour turn out to be fraud.
        int before = aws.api().jobs().size();
        PartitionId five = PartitionId.parse("ads.clicks/" + DAY + "T05");
        engine.rows("DELETE FROM ads.clicks WHERE " + within(five.period()) + " AND click_id LIKE '%7-1'");
        cluster.arrived(five);
        await(BILLS, partition -> partition.get("version").asInt() == 2);
        List<List<String>> corrected = compare(result, "advertisers_billed_again");
        require(!corrected.equals(bills), "The correction changed nothing");
        result.put("jobs_for_a_corrected_hour", aws.api().jobs().size() - before);

        // An hour of clicks is delivered twice. The check finds it, and nobody downstream notices.
        PartitionId six = PartitionId.parse("ads.clicks/" + DAY + "T06");
        engine.rows("INSERT INTO ads.clicks SELECT * FROM ads.clicks WHERE " + within(six.period()));
        cluster.arrived(six);
        JsonNode blocked = await(six, partition -> partition.get("state").asText().equals("BLOCKED"));
        result.put("duplicate_delivery", blocked.get("problems").get(0).asText());
        require(engine.rows(ACTUAL).equals(corrected), "Bad data got through");
        require(aws.api().violations().isEmpty(), aws.api().violations().toString());
        return result;
    }

    private List<List<String>> compare(Map<String, Object> result, String name) throws Exception {
        List<List<String>> bills = engine.rows(ACTUAL);
        List<List<String>> expected = engine.rows(EXPECTED);
        List<List<String>> wrong = bills.stream().filter(bill -> !expected.contains(bill)).limit(5).toList();
        require(!bills.isEmpty() && bills.equals(expected), bills.size() + " bills instead of " + expected.size() + ", wrong: " + wrong);
        result.put(name, bills.size());
        return bills;
    }

    private static String within(Period hour) {
        return "event_time >= TIMESTAMP '%s:00:00' AND event_time < TIMESTAMP '%s:00:00'".formatted(hour.toString().replace('T', ' '),
                hour.plus(1).toString().replace('T', ' '));
    }

    private JsonNode await(PartitionId id, Predicate<JsonNode> condition) throws Exception {
        for (long end = System.nanoTime() + Duration.ofMinutes(40).toNanos(); System.nanoTime() < end; Thread.sleep(500)) {
            JsonNode partition = cluster.find(id);
            if (condition.test(partition)) {
                return partition;
            }
        }
        throw new AssertionError("Still " + cluster.find(id) + ", " + cluster.get("/v1/datasets/" + id.dataset() + "/health"));
    }

    private static void require(boolean condition, String message) {
        if (!condition) {
            throw new AssertionError(message);
        }
    }
}
