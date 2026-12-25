package io.github.yasaswinivardhireddy.headgate.testkit.sim;

import io.github.yasaswinivardhireddy.headgate.control.Controller;
import io.github.yasaswinivardhireddy.headgate.control.Dispatcher;
import io.github.yasaswinivardhireddy.headgate.control.Intake;
import io.github.yasaswinivardhireddy.headgate.control.Timing;
import io.github.yasaswinivardhireddy.headgate.model.Catalog;
import io.github.yasaswinivardhireddy.headgate.model.Dataset;
import io.github.yasaswinivardhireddy.headgate.model.Partition;
import io.github.yasaswinivardhireddy.headgate.model.PartitionId;
import io.github.yasaswinivardhireddy.headgate.model.Period;
import io.github.yasaswinivardhireddy.headgate.model.State;
import io.github.yasaswinivardhireddy.headgate.port.Counts;
import io.github.yasaswinivardhireddy.headgate.port.Hints;
import io.github.yasaswinivardhireddy.headgate.port.Lake;
import io.github.yasaswinivardhireddy.headgate.port.Progress;
import io.github.yasaswinivardhireddy.headgate.port.SparkJobs;
import io.github.yasaswinivardhireddy.headgate.port.Store;
import io.github.yasaswinivardhireddy.headgate.testkit.Oracle;
import java.lang.reflect.InvocationHandler;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.PriorityQueue;
import java.util.Random;
import java.util.SortedMap;
import java.util.TreeMap;
import java.util.function.Function;
import java.util.stream.Stream;

/**
 * The whole system in memory, with a clock that jumps from one event to the next. Everything that can go wrong does, as
 * often as {@link Trouble} says, and always in the same way for the same seed.
 *
 * <p>All work goes through the ports. So stopping before or after any call of a port covers every point where a crash can
 * matter, and letting another instance work between two calls covers every way in which two instances can interleave.
 */
public final class World {

    /**
     * Probabilities, except for the last two.
     *
     * @param manualFix someone changes a partition by hand just before it is published
     * @param crash     an instance dies at a call
     * @param interrupt another instance gets something done between two calls
     * @param crashAt   number of the call at which an instance dies, or 0
     * @param after     whether it dies after that call instead of before
     */
    public record Trouble(double lostEvent, double repeatedHint, double failedJob, double failedQuery, double badBuild,
                          double manualFix, double crash, double interrupt, long crashAt, boolean after) {

        public static final Trouble NONE = new Trouble(0, 0, 0, 0, 0, 0, 0, 0, 0, false);
        public static final Trouble PLENTY = new Trouble(0.3, 0.2, 0.15, 0.2, 0.05, 0.05, 0.005, 0.05, 0, false);

        public static Trouble crashAt(long call, boolean after) {
            return new Trouble(0, 0, 0, 0, 0, 0, 0, 0, call, after);
        }
    }

    private static final Timing TIMING = Timing.DEFAULT;
    private static final Duration VISIBILITY = Duration.ofSeconds(30);

    /** Like a process that is killed. Not an Exception, so that nothing can catch it by accident. */
    private static final class Crash extends Error {
        Crash() {
            super("killed", null, false, false);
        }
    }

    private record Event(Instant at, long order, Runnable action) implements Comparable<Event> {
        @Override
        public int compareTo(Event other) {
            return at.equals(other.at) ? Long.compare(order, other.order) : at.compareTo(other.at);
        }
    }

    private static final class Run {
        final String id;
        final PartitionId partition;
        final int vcpu;
        final Instant endsAt;
        Progress<Void> progress = Progress.active();

        Run(String id, PartitionId partition, int vcpu, Instant endsAt) {
            this.id = id;
            this.partition = partition;
            this.vcpu = vcpu;
            this.endsAt = endsAt;
        }
    }

    public final MemoryStore store;
    public final MemoryLake lake = new MemoryLake();
    public final Intake intake;
    private final Clock clock = new Clock() {
        @Override
        public Instant instant() {
            return now;
        }

        @Override
        public ZoneId getZone() {
            return ZoneOffset.UTC;
        }

        @Override
        public Clock withZone(ZoneId zone) {
            throw new UnsupportedOperationException();
        }
    };

    private final Catalog catalog;
    private final int limit;
    private final Trouble trouble;
    private final Random random;
    private final Function<Dataset, Duration> durations;
    private final List<Controller> controllers = new ArrayList<>();
    private final List<Dispatcher> dispatchers = new ArrayList<>();
    private final PriorityQueue<Event> events = new PriorityQueue<>();
    private final List<PartitionId> hints = new ArrayList<>();
    private final Map<String, Run> runsByToken = new HashMap<>();
    private final Map<String, Run> runs = new HashMap<>();
    private final Map<String, Progress<List<Long>>> queries = new HashMap<>();
    private final Map<String, Instant> queryEnds = new HashMap<>();
    private final Map<PartitionId, Integer> failures = new HashMap<>();
    private Instant now;
    private long order;
    private int depth;
    private int leader;
    private boolean isQuiet;

    private long calls;
    private long crashes;
    private long started;
    private double vcpuHours;
    private int mostVcpu;

    public World(Collection<Dataset> datasets, int limit, Instant start, Trouble trouble, long seed,
                 Function<Dataset, Duration> durations) {
        this.catalog = new Catalog(datasets);
        this.limit = limit;
        this.now = start;
        this.trouble = trouble;
        this.random = new Random(seed);
        this.durations = durations;
        this.store = new MemoryStore(clock);
        Store unreliableStore = unreliable(Store.class, store);
        Hints unreliableHints = unreliable(Hints.class, this::enqueue);
        SparkJobs spark = unreliable(SparkJobs.class, new Spark());
        Counts counts = unreliable(Counts.class, new Queries());
        Lake unreliableLake = unreliable(Lake.class, lake);
        for (int i = 0; i < 3; i++) {
            controllers.add(new Controller(() -> catalog, unreliableStore, unreliableHints, spark, counts, unreliableLake, TIMING,
                    clock, (before, after) -> { }));
            dispatchers.add(new Dispatcher("instance-" + i, () -> catalog, unreliableStore, unreliableHints, limit, TIMING, clock));
        }
        this.intake = new Intake(unreliableStore, unreliableHints, unreliableLake, TIMING, clock);
    }

    public Catalog catalog() {
        return catalog;
    }

    public Instant now() {
        return now;
    }

    /** Calls to any port so far. Every one of them is a possible place to crash. */
    public long calls() {
        return calls;
    }

    public long crashes() {
        return crashes;
    }

    public long jobsStarted() {
        return started;
    }

    public double vcpuHours() {
        return vcpuHours;
    }

    public int mostVcpu() {
        return mostVcpu;
    }

    /** A producer writes a period now and says so. */
    public void arrive(PartitionId id, long content, boolean isBad) {
        lake.write(id, content, isBad);
        ask(() -> intake.arrived(catalog.find(id.dataset()).orElseThrow(), id));
    }

    /** A producer says again that a period is there, without having changed it. */
    public void announceAgain(PartitionId id) {
        ask(() -> intake.arrived(catalog.find(id.dataset()).orElseThrow(), id));
    }

    public void rebuild(PartitionId id) {
        ask(() -> intake.rebuild(id));
    }

    /** Clients try again when there is no answer, and then it may be too late already. */
    private void ask(Runnable request) {
        if (!survive(request)) {
            at(now.plusSeconds(random.nextInt(7200)), () -> ask(request));
        }
    }

    public void at(Instant time, Runnable action) {
        events.add(new Event(time, order++, action));
    }

    /** Runs until nothing is left to do. */
    public void settle() {
        int rounds = 0;
        while (true) {
            if (++rounds > 200_000) {
                throw new IllegalStateException("this never ends: " + store.all().stream()
                        .filter(p -> p.state().isBusy() || p.announce()).limit(5).toList());
            }
            boolean isBusy = false;
            while (!events.isEmpty() && !events.peek().at().isAfter(now)) {
                events.poll().action().run();
                isBusy = true;
            }
            store.setIndexLagging(trouble.interrupt() > 0 && random.nextDouble() < 0.3);
            while (!hints.isEmpty()) {
                handle(hints.remove(random.nextInt(hints.size())));
                isBusy = true;
            }
            if (lead() || isBusy || !hints.isEmpty()) {
                continue;
            }
            store.setIndexLagging(false);
            Instant next = nextMoment();
            if (next == null) {
                return;
            }
            now = next.isAfter(now) ? next : now.plusMillis(1);
        }
    }

    private Instant nextMoment() {
        Stream<Instant> times = store.pending().stream().flatMap(partition -> Stream.of(
                Optional.ofNullable(partition.lookAt()).filter(time -> partition.state() != State.QUEUED),
                Optional.ofNullable(partition.notBefore()).filter(time -> partition.state() == State.QUEUED && time.isAfter(now)),
                Optional.of(now.plus(TIMING.term())).filter(time -> partition.state() == State.QUEUED)).flatMap(Optional::stream));
        Stream<Instant> next = events.isEmpty() ? Stream.of() : Stream.of(events.peek().at());
        return Stream.concat(times, next).min(Comparator.naturalOrder()).orElse(null);
    }

    /** What the leader does every second. When it dies, the next instance has to wait until its term is over. */
    private boolean lead() {
        Dispatcher dispatcher = dispatchers.get(leader % dispatchers.size());
        boolean[] isBusy = {false};
        boolean survived = survive(() -> {
            if (dispatcher.leads()) {
                List<PartitionId> ready = dispatcher.dispatch();
                isBusy[0] = !ready.isEmpty();
                ready.forEach(this::handle);
                isBusy[0] |= dispatcher.sweep() > 0;
            }
        });
        leader += survived ? 0 : 1;
        return isBusy[0];
    }

    /** Hands a hint to some instance. If that one dies, the queue delivers the hint again, as SQS does. */
    private void handle(PartitionId id) {
        if (!survive(() -> controllers.get(random.nextInt(controllers.size())).look(id))) {
            at(now.plus(VISIBILITY), () -> hints.add(id));
        }
    }

    private boolean survive(Runnable work) {
        depth++;
        try {
            work.run();
            return true;
        } catch (Crash e) {
            crashes++;
            return false;
        } finally {
            depth--;
        }
    }

    private void enqueue(Collection<PartitionId> ids) {
        for (PartitionId id : ids) {
            hints.add(id);
            if (chance(trouble.repeatedHint())) {
                at(now.plusSeconds(random.nextInt(120)), () -> hints.add(id));
            }
        }
    }

    /** EMR and Athena report through EventBridge, which may lose an event or send it twice. */
    private void report(PartitionId id) {
        if (!chance(trouble.lostEvent())) {
            enqueue(List.of(id));
        }
    }

    private boolean chance(double probability) {
        return probability > 0 && !isQuiet && random.nextDouble() < probability;
    }

    /** From now on nothing goes wrong any more. Used to see where the system settles. */
    public void calmDown() {
        isQuiet = true;
    }

    @SuppressWarnings("unchecked")
    private <T> T unreliable(Class<T> port, T target) {
        return (T) Proxy.newProxyInstance(port.getClassLoader(), new Class<?>[] {port}, (proxy, method, arguments) -> {
            long call = ++calls;
            if (depth < 3 && chance(trouble.interrupt())) {
                interrupt();
            }
            if (call == trouble.crashAt() && !trouble.after() || chance(trouble.crash() / 2)) {
                throw new Crash();
            }
            if (method.getName().equals("publish") && !lake.isPublished((String) arguments[2]) && chance(trouble.manualFix())) {
                lake.write(new PartitionId(((Dataset) arguments[0]).id(), (Period) arguments[1]), random.nextLong(), false);
            }
            Object result;
            try {
                result = method.isDefault() ? InvocationHandler.invokeDefault(proxy, method, arguments)
                        : method.invoke(target, arguments);
            } catch (InvocationTargetException e) {
                throw e.getCause();
            }
            require(store.capacityInUse().values().stream().mapToInt(Integer::intValue).sum() <= limit, "more than %d vCPU reserved", limit);
            if (call == trouble.crashAt() && trouble.after() || chance(trouble.crash() / 2)) {
                throw new Crash();
            }
            return result;
        });
    }

    /** Others get a few turns: a job ends, a producer calls, or another instance does something. */
    private void interrupt() {
        for (int turns = 1 + random.nextInt(4); turns > 0; turns--) {
            takeTurn();
        }
    }

    private void takeTurn() {
        int choice = random.nextInt(10);
        if (choice == 0 && !events.isEmpty() && events.peek().at().isBefore(now.plusSeconds(60))) {
            events.poll().action().run();
        } else if (choice < 5 && !hints.isEmpty()) {
            handle(hints.remove(random.nextInt(hints.size())));
        } else {
            Dispatcher dispatcher = dispatchers.get(random.nextInt(dispatchers.size()));
            survive(() -> dispatcher.dispatch().forEach(this::handle));
        }
    }

    private final class Spark implements SparkJobs {

        @Override
        public String start(SparkJob job) {
            Run known = runsByToken.get(job.token());
            if (known != null) {
                return known.id;
            }
            PartitionId id = Oracle.output(job.arguments());
            require(runs.values().stream().noneMatch(run -> run.partition.equals(id) && isActive(run)),
                    "%s is already being built", id);
            int inUse = job.vcpu() + runs.values().stream().filter(this::isActive).mapToInt(run -> run.vcpu).sum();
            require(inUse <= limit, "%d vCPU in use, and only %d allowed", inUse, limit);
            mostVcpu = Math.max(mostVcpu, inUse);

            Duration typical = durations.apply(catalog.find(id.dataset()).orElseThrow());
            Duration takes = trouble.interrupt() == 0 ? typical : typical.multipliedBy(50 + random.nextInt(100)).dividedBy(100);
            Run run = new Run("run-" + ++started, id, job.vcpu(), now.plus(takes));
            vcpuHours += job.vcpu() * takes.toSeconds() / 3600.0;
            runsByToken.put(job.token(), run);
            runs.put(run.id, run);
            at(run.endsAt, () -> finish(run, job));
            return run.id;
        }

        private void finish(Run run, SparkJob job) {
            // At most two failures in a row, so that three attempts are enough.
            boolean fails = failures.getOrDefault(run.partition, 0) < 2 && chance(trouble.failedJob());
            failures.merge(run.partition, fails ? 1 : 0, (before, one) -> one == 0 ? 0 : before + one);
            if (!fails || random.nextBoolean()) { // A job can fail after it wrote everything.
                SortedMap<String, Long> inputs = new TreeMap<>();
                Oracle.inputs(job.arguments()).forEach((input, snapshot) -> {
                    MemoryLake.Content content = lake.read(PartitionId.parse(input), snapshot);
                    require(!content.isBad(), "%s was built from bad data", run.partition);
                    inputs.put(input, content.value());
                });
                lake.stage(run.partition, job.token(), Oracle.contentOf(run.partition, inputs), chance(trouble.badBuild()));
            }
            run.progress = fails ? Progress.failed("out of memory") : Progress.succeeded(null);
            report(run.partition);
        }

        private boolean isActive(Run run) {
            return run.progress.status() == Progress.Status.ACTIVE;
        }

        @Override
        public Progress<Void> look(String jobRun) {
            return runs.get(jobRun).progress;
        }
    }

    private final class Queries implements Counts {

        @Override
        public String start(String token, Dataset dataset, Period period, String snapshot) {
            String id = "query-" + token;
            if (!queryEnds.containsKey(id)) {
                queryEnds.put(id, now.plusSeconds(2));
                boolean isBad = lake.read(new PartitionId(dataset.id(), period), snapshot).isBad();
                boolean fails = chance(trouble.failedQuery());
                queries.put(id, fails ? Progress.failed("cluster lost") : Progress.succeeded(List.of(1000L, isBad ? 5L : 0L)));
                at(queryEnds.get(id), () -> report(new PartitionId(dataset.id(), period)));
            }
            return id;
        }

        @Override
        public Progress<List<Long>> look(String query) {
            return queryEnds.get(query).isAfter(now) ? Progress.active() : queries.get(query);
        }
    }

    /** Partitions that nobody works on, although their inputs are complete and newer than what they were built from. */
    public List<Partition> outdated() {
        List<Partition> outdated = new ArrayList<>();
        for (Partition partition : store.all()) {
            boolean isIdle = partition.state() == State.WAITING || partition.state() == State.AVAILABLE;
            if (isIdle && catalog.find(partition.id().dataset()).orElseThrow().isBuiltHere()) {
                List<PartitionId> needed = catalog.inputs(partition.id());
                SortedMap<String, String> versions = new TreeMap<>();
                store.find(needed).forEach((id, input) -> versions.put(id.toString(), input.versionAndSnapshot()));
                boolean isComplete = needed.stream().allMatch(id -> store.find(id).filter(Partition::isAvailable).isPresent());
                if (isComplete && !versions.equals(partition.builtFrom())) {
                    outdated.add(partition);
                }
            }
        }
        return outdated;
    }

    /** How a partition differs from what a build from scratch would give now. Empty when it does not. */
    public List<String> differences(PartitionId id) {
        Partition partition = store.find(id).orElseGet(() -> Partition.unknown(id));
        Optional<Long> visible = lake.visible(id);
        List<String> differences = new ArrayList<>();
        Optional<Long> expected = Oracle.expected(catalog, id, lake::visible);
        if (!visible.equals(expected)) {
            differences.add("%s contains %s instead of %s: %s".formatted(id, visible, expected, partition));
        }
        if (!visible.equals(Optional.ofNullable(partition.snapshot()).map(snapshot -> lake.read(id, snapshot).value()))) {
            differences.add("%s contains %s, which is not what is recorded: %s".formatted(id, visible, partition));
        }
        if (catalog.find(id.dataset()).orElseThrow().isBuiltHere() && lake.timesPublished(id) != partition.version()) {
            differences.add("%s was published %d times: %s".formatted(id, lake.timesPublished(id), partition));
        }
        return differences;
    }

    private static void require(boolean condition, String message, Object... arguments) {
        if (!condition) {
            throw new AssertionError(message.formatted(arguments));
        }
    }
}
