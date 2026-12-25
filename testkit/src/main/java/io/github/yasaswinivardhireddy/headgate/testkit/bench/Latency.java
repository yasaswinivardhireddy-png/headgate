package io.github.yasaswinivardhireddy.headgate.testkit.bench;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.yasaswinivardhireddy.headgate.model.Dataset;
import io.github.yasaswinivardhireddy.headgate.model.Dataset.Build;
import io.github.yasaswinivardhireddy.headgate.model.Dataset.Input;
import io.github.yasaswinivardhireddy.headgate.model.Grain;
import io.github.yasaswinivardhireddy.headgate.model.PartitionId;
import io.github.yasaswinivardhireddy.headgate.model.Period;
import io.github.yasaswinivardhireddy.headgate.testkit.Ads;
import io.github.yasaswinivardhireddy.headgate.testkit.aws.AwsApi.Faults;
import io.github.yasaswinivardhireddy.headgate.testkit.aws.AwsApi.Work;
import io.github.yasaswinivardhireddy.headgate.testkit.aws.LocalAws;
import io.github.yasaswinivardhireddy.headgate.testkit.aws.PretendEngine;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

/**
 * How long it takes from the moment a producer announces the last input until EMR is asked to start the job that waited for
 * it. All of AWS is on this machine, so this is what Headgate itself adds, without the network.
 *
 * <pre>java -cp ... Latency service/target/headgate.jar testkit/target/native 1000 20 results/latency.json</pre> announces
 * 1000 periods, 20 every second.
 */
public final class Latency {

    private static final int DATASETS = 20;
    private static final int WARM_UP = 200;

    private Latency() {
    }

    public static void main(String[] args) {
        try {
            Path logs = Files.createDirectories(Path.of("target/latency-logs"));
            try (LocalAws aws = new LocalAws(Path.of(args[1]).toAbsolutePath(), "localhost", tables -> new PretendEngine(tables, Duration.ZERO),
                    Faults.NONE)) {
                Map<String, String> environment = new HashMap<>(aws.environment());
                environment.put("SPRING_APPLICATION_JSON",
                        "{\"headgate\": {\"max-vcpu\": 8000, \"catalog\": {\"s3.path-style-access\": \"true\"}}}");
                try (Cluster cluster = new Cluster(Path.of(args[0]).toAbsolutePath(), 3, environment, logs)) {
                    String json = new ObjectMapper().writerWithDefaultPrettyPrinter()
                            .writeValueAsString(run(aws, cluster, Integer.parseInt(args[2]), Integer.parseInt(args[3])));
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

    private static Map<String, Object> run(LocalAws aws, Cluster cluster, int count, int perSecond) throws Exception {
        PretendEngine engine = (PretendEngine) aws.engine();
        int hours = (count + WARM_UP) / DATASETS;
        Period last = Period.lastComplete(Grain.HOUR, Instant.now());
        LocalDate first = LocalDate.ofInstant(last.plus(-hours).completeAt(), ZoneOffset.UTC).minusDays(1);
        for (int i = 0; i < DATASETS; i++) {
            Dataset events = new Dataset("load.events" + i, "ingest", Grain.HOUR, "at", 60 * 24 * 365, first, List.of(), null);
            Dataset counts = new Dataset("load.counts" + i, "team" + i % 4, Grain.HOUR, "at", 60 * 24 * 365, first, List.of(),
                    new Build(List.of(new Input(events.id(), 0, 0)), Ads.JAR, "Job", 8, 3, 60));
            engine.createTable(events);
            engine.createTable(counts);
            for (int hour = 0; hour < hours; hour++) {
                engine.write(new PartitionId(events.id(), last.plus(-hour)), hour, false);
            }
            cluster.define(events);
            cluster.define(counts);
        }
        Map<PartitionId, Instant> announced = new ConcurrentHashMap<>();
        try (ExecutorService producers = Executors.newCachedThreadPool()) {
            long start = System.nanoTime();
            for (int i = 0; i < count + WARM_UP; i++) {
                PartitionId events = new PartitionId("load.events" + i % DATASETS, last.plus(-(i / DATASETS)));
                long wait = start + i * 1_000_000_000L / perSecond - System.nanoTime();
                Thread.sleep(Math.max(0, wait / 1_000_000));
                boolean counts = i >= WARM_UP;
                producers.submit(() -> {
                    if (counts) {
                        announced.put(new PartitionId(events.dataset().replace("events", "counts"), events.period()), Instant.now());
                    }
                    cluster.arrived(events);
                    return null;
                });
            }
        }
        for (int i = 0; aws.api().jobs().size() < count + WARM_UP; i++) {
            if (i == 600) {
                throw new AssertionError("Only " + aws.api().jobs().size() + " jobs were started");
            }
            Thread.sleep(100);
        }
        List<Long> millis = new ArrayList<>();
        for (Work job : aws.api().jobs()) {
            if (announced.containsKey(job.output())) {
                millis.add(Duration.between(announced.get(job.output()), job.startedAt).toMillis());
            }
        }
        millis.sort(null);
        Map<String, Object> result = new LinkedHashMap<>();
        result.put("announcements", millis.size());
        result.put("per_second", perSecond);
        result.put("service_processes", 3);
        result.put("p50_ms", millis.get(millis.size() / 2));
        result.put("p95_ms", millis.get(millis.size() * 95 / 100));
        result.put("p99_ms", millis.get(millis.size() * 99 / 100));
        result.put("max_ms", millis.get(millis.size() - 1));
        return result;
    }
}
