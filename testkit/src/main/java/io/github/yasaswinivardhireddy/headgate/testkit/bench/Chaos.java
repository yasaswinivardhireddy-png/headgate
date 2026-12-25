package io.github.yasaswinivardhireddy.headgate.testkit.bench;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.yasaswinivardhireddy.headgate.model.Catalog;
import io.github.yasaswinivardhireddy.headgate.model.Dataset;
import io.github.yasaswinivardhireddy.headgate.model.Partition;
import io.github.yasaswinivardhireddy.headgate.model.PartitionId;
import io.github.yasaswinivardhireddy.headgate.model.Period;
import io.github.yasaswinivardhireddy.headgate.testkit.Ads;
import io.github.yasaswinivardhireddy.headgate.testkit.Oracle;
import io.github.yasaswinivardhireddy.headgate.testkit.aws.AwsApi.Faults;
import io.github.yasaswinivardhireddy.headgate.testkit.aws.LocalAws;
import io.github.yasaswinivardhireddy.headgate.testkit.aws.PretendEngine;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.locks.Lock;
import java.util.concurrent.locks.ReentrantLock;
import java.util.stream.IntStream;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.util.SnapshotUtil;
import software.amazon.awssdk.services.sqs.model.QueueAttributeName;

/**
 * Runs the real service in three processes and kills them again and again while data arrives, events get lost, and jobs and
 * queries fail. In the end the lake must contain exactly what a build from scratch would give, published once per version.
 *
 * <pre>java -cp testkit/target/classes:... Chaos service/target/headgate.jar testkit/target/native 40 results/chaos.json</pre>
 */
public final class Chaos {

    private static final LocalDate FIRST = LocalDate.of(2026, 12, 20);
    private static final int DAYS = 3;
    private static final int LIMIT = 64;
    private static final Faults FAULTS = new Faults(0.2, 0.2, 0.1, 0.1);

    private final Catalog catalog = new Catalog(Ads.datasets(FIRST));
    private final List<PartitionId> partitions = catalog.all().stream().flatMap(dataset -> dataset.firstPeriod()
            .to(Period.containing(dataset.grain(), FIRST.plusDays(DAYS).atTime(1, 0)))
            .map(period -> new PartitionId(dataset.id(), period))).toList();
    private final Map<String, Lock> writers = new ConcurrentHashMap<>();
    private final Random random = new Random(7);
    private final LocalAws aws;
    private final PretendEngine engine;
    private final Cluster cluster;

    private Chaos(LocalAws aws, Cluster cluster) {
        this.aws = aws;
        this.engine = (PretendEngine) aws.engine();
        this.cluster = cluster;
    }

    public static void main(String[] args) {
        try {
            System.exit(run(args));
        } catch (Exception | AssertionError e) {
            e.printStackTrace();
            System.exit(2); // Some emulators have threads that would keep the process alive.
        }
    }

    private static int run(String[] args) throws Exception {
        int kills = Integer.parseInt(args[2]);
        Path logs = Files.createDirectories(Path.of("target/chaos-logs"));
        try (LocalAws aws = new LocalAws(Path.of(args[1]).toAbsolutePath(), "localhost",
                tables -> new PretendEngine(tables, Duration.ofMillis(400)), FAULTS)) {
            Map<String, String> environment = new HashMap<>(aws.environment());
            environment.put("SPRING_APPLICATION_JSON", """
                    {"headgate": {"max-vcpu": %d, "poll-millis": 200, "catalog": {"s3.path-style-access": "true"},
                     "timing": {"start": "2s", "run": "2s", "check": "2s", "announce": "2s", "retry": "300ms", "patience": "20s",
                                "term": "2s"}}}""".formatted(LIMIT));
            try (Cluster cluster = new Cluster(Path.of(args[0]).toAbsolutePath(), 3, environment, logs)) {
                Map<String, Object> result = new Chaos(aws, cluster).run(kills);
                String json = new ObjectMapper().writerWithDefaultPrettyPrinter().writeValueAsString(result);
                System.out.println(json);
                Files.createDirectories(Path.of(args[3]).toAbsolutePath().getParent());
                Files.writeString(Path.of(args[3]), json + "\n");
                return ((List<?>) result.get("problems")).isEmpty() ? 0 : 1;
            }
        }
    }

    private Map<String, Object> run(int kills) throws Exception {
        long started = System.nanoTime();
        for (Dataset dataset : catalog.all()) {
            engine.createTable(dataset);
        }
        for (Dataset dataset : inOrder()) {
            cluster.define(dataset);
        }
        int arrivals = 0;
        try (ExecutorService producers = Executors.newCachedThreadPool()) {
            List<Future<?>> running = new ArrayList<>();
            for (PartitionId id : partitions) {
                if (!catalog.find(id.dataset()).orElseThrow().isBuiltHere()) {
                    List<Boolean> deliveries = new ArrayList<>(); // Whether each of them is bad. The last one is good.
                    if (random.nextInt(10) == 0) {
                        deliveries.add(true);
                    }
                    IntStream.rangeClosed(0, random.nextInt(5) == 0 ? 1 : 0).forEach(i -> deliveries.add(false));
                    long seed = random.nextLong();
                    arrivals += deliveries.size();
                    running.add(producers.submit(() -> produce(id, deliveries, new Random(seed), kills)));
                }
            }
            for (int i = 0; i < kills; i++) {
                Thread.sleep(500 + random.nextInt(2000));
                cluster.crashOne();
            }
            for (Future<?> producer : running) {
                producer.get();
            }
        }
        System.out.printf("%d arrivals announced and %d processes killed after %d s%n", arrivals, kills, seconds(started));

        Map<PartitionId, JsonNode> end = settle();
        List<String> problems = new ArrayList<>(aws.api().violations());
        int versions = 0;
        for (PartitionId id : partitions) {
            versions += verify(id, end.get(id), problems);
        }
        if (aws.api().mostVcpu() > LIMIT) {
            problems.add("used " + aws.api().mostVcpu() + " vCPU");
        }
        cluster.get("/v1/capacity").get("inUse").forEach(vcpu -> {
            if (vcpu.asInt() != 0) {
                problems.add("capacity was not given back");
            }
        });
        Map<String, Object> result = new LinkedHashMap<>();
        result.put("processes_killed", kills);
        result.put("events_lost", FAULTS.lostEvent());
        result.put("events_repeated", FAULTS.repeatedEvent());
        result.put("jobs_failing", FAULTS.failedJob());
        result.put("queries_failing", FAULTS.failedQuery());
        result.put("partitions", partitions.size());
        result.put("arrivals", arrivals);
        result.put("jobs", aws.api().jobs().size());
        result.put("versions_published", versions);
        result.put("most_vcpu", aws.api().mostVcpu());
        result.put("vcpu_limit", LIMIT);
        result.put("seconds", seconds(started));
        result.put("problems", problems);
        return result;
    }

    /** Inputs before the datasets that need them. */
    private List<Dataset> inOrder() {
        List<Dataset> ordered = new ArrayList<>();
        while (ordered.size() < catalog.all().size()) {
            Set<String> known = new HashSet<>(ordered.stream().map(Dataset::id).toList());
            catalog.all().stream().filter(dataset -> !known.contains(dataset.id())).filter(dataset -> !dataset.isBuiltHere()
                    || dataset.build().inputs().stream().allMatch(input -> known.contains(input.dataset()))).forEach(ordered::add);
        }
        return ordered;
    }

    private Void produce(PartitionId id, List<Boolean> deliveries, Random times, int kills) throws Exception {
        for (boolean isBad : deliveries) {
            Thread.sleep(times.nextInt(Math.max(5_000, kills * 1_000)));
            Lock writer = writers.computeIfAbsent(id.dataset(), dataset -> new ReentrantLock()); // Every source has one.
            writer.lock();
            try {
                engine.write(id, times.nextLong(), isBad);
            } finally {
                writer.unlock();
            }
            cluster.arrived(id);
        }
        return null;
    }

    /**
     * Waits until nothing is going on any more. What failed for good is started again, as people would do. States are read one
     * after the other, so they only count when nothing has changed between two rounds.
     */
    private Map<PartitionId, JsonNode> settle() throws Exception {
        Map<PartitionId, JsonNode> before = Map.of();
        for (int round = 0; round < 200; round++) {
            Map<PartitionId, JsonNode> now = new HashMap<>();
            boolean isBusy = !aws.sqs().getQueueAttributes(r -> r.queueUrl(aws.queueUrl()).attributeNames(
                    QueueAttributeName.APPROXIMATE_NUMBER_OF_MESSAGES, QueueAttributeName.APPROXIMATE_NUMBER_OF_MESSAGES_NOT_VISIBLE))
                    .attributes().values().stream().allMatch("0"::equals);
            for (PartitionId id : partitions) {
                JsonNode partition = cluster.find(id);
                now.put(id, partition);
                String state = partition.get("state").asText();
                Dataset dataset = catalog.find(id.dataset()).orElseThrow();
                if (dataset.isBuiltHere() && (state.equals("FAILED") || state.equals("BLOCKED"))) {
                    cluster.rebuild(id, dataset.owner());
                    isBusy = true;
                } else if (state.equals("FAILED")) {
                    cluster.arrived(id);
                    isBusy = true;
                }
                isBusy |= !Set.of("AVAILABLE", "WAITING", "BLOCKED").contains(state) || !isCurrent(id, dataset, partition, now);
            }
            if (!isBusy && now.equals(before)) {
                return now;
            }
            before = isBusy ? Map.of() : now;
            Thread.sleep(3000); // Longer than any wait in the timing above.
        }
        throw new IllegalStateException("This does not come to rest. See target/chaos-logs.");
    }

    /** Whether it was built from the versions of its inputs that are published now, or cannot be built at all. */
    private boolean isCurrent(PartitionId id, Dataset dataset, JsonNode partition, Map<PartitionId, JsonNode> known) throws Exception {
        if (!dataset.isBuiltHere()) {
            return true;
        }
        boolean isCurrent = true;
        for (PartitionId input : catalog.inputs(id)) {
            JsonNode now = known.containsKey(input) ? known.get(input) : cluster.find(input);
            if (now.get("version").asInt() == 0) {
                return true;
            }
            isCurrent &= (now.get("version").asText() + "@" + now.path("snapshot").asText())
                    .equals(partition.get("builtFrom").path(input.toString()).asText());
        }
        return isCurrent;
    }

    private int verify(PartitionId id, JsonNode partition, List<String> problems) {
        Optional<Long> expected = Oracle.expected(catalog, id, engine::visible);
        Optional<Long> visible = engine.visible(id);
        if (!visible.equals(expected)) {
            problems.add("%s contains %s instead of %s: %s".formatted(id, visible, expected, partition));
        }
        int version = partition.get("version").asInt();
        if (partition.get("state").asText().equals("BLOCKED")) {
            problems.add("The last delivery of " + id + " was good: " + partition); // Builds were asked for again.
        }
        if (catalog.find(id.dataset()).orElseThrow().isBuiltHere()) {
            Set<String> tokens = new HashSet<>();
            for (int build = 1; build <= 1000; build++) {
                int number = build;
                tokens.add(Partition.unknown(id).with(d -> d.build = number).token());
            }
            int published = 0;
            for (Snapshot snapshot : SnapshotUtil.currentAncestors(aws.catalog().loadTable(TableIdentifier.parse(id.dataset())))) {
                String token = snapshot.summary().getOrDefault("published-wap-id", snapshot.summary().get("wap.id"));
                published += tokens.contains(token) ? 1 : 0;
            }
            if (published != version) {
                problems.add("%s was published %d times: %s".formatted(id, published, partition));
            }
        }
        return version;
    }

    private static long seconds(long since) {
        return Duration.ofNanos(System.nanoTime() - since).toSeconds();
    }
}
