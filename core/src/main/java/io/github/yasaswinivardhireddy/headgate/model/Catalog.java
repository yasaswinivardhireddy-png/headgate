package io.github.yasaswinivardhireddy.headgate.model;

import io.github.yasaswinivardhireddy.headgate.model.Dataset.Build;
import io.github.yasaswinivardhireddy.headgate.model.Dataset.Input;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.regex.Pattern;

/** All datasets and how they depend on each other. Immutable. */
public final class Catalog {

    public static final int SMALLEST_JOB = 8;
    private static final Pattern ID = Pattern.compile("[a-z][a-z0-9_]{0,60}\\.[a-z][a-z0-9_]{0,60}");
    private static final Pattern COLUMN = Pattern.compile("[a-z_][a-z0-9_]{0,60}");
    private static final Pattern JAR = Pattern.compile("s3://[a-z0-9.-]+/[\\w./-]+\\.jar");
    private static final Pattern CLASS = Pattern.compile("[A-Za-z_][\\w.$]*");

    private record Use(Dataset consumer, Input input) {
    }

    private final Map<String, Dataset> datasets = new TreeMap<>();
    private final Map<String, List<Use>> uses = new HashMap<>();

    /** Refuses datasets that contradict each other, such as two that are built from one another. */
    public Catalog(Collection<Dataset> all) {
        all.forEach(dataset -> datasets.put(dataset.id(), dataset));
        for (Dataset dataset : datasets.values()) {
            validate(dataset);
            if (dataset.isBuiltHere()) {
                dataset.build().inputs().forEach(input ->
                        uses.computeIfAbsent(input.dataset(), id -> new ArrayList<>()).add(new Use(dataset, input)));
            }
        }
        Set<String> done = new HashSet<>();
        datasets.keySet().forEach(id -> refuseCycles(id, new ArrayList<>(), done));
    }

    public Catalog with(Dataset dataset) {
        Map<String, Dataset> next = new HashMap<>(datasets);
        next.put(dataset.id(), dataset);
        return new Catalog(next.values());
    }

    public Collection<Dataset> all() {
        return datasets.values();
    }

    public Optional<Dataset> find(String id) {
        return Optional.ofNullable(datasets.get(id));
    }

    public List<String> owners() {
        return datasets.values().stream().map(Dataset::owner).distinct().sorted().toList();
    }

    /** The partitions that must be available before this one can be built. */
    public List<PartitionId> inputs(PartitionId id) {
        Dataset dataset = datasets.get(id.dataset());
        return dataset.build().inputs().stream()
                .flatMap(input -> periods(input, id.period()).stream().map(period -> new PartitionId(input.dataset(), period)))
                .distinct().toList();
    }

    /** The partitions that are built from this one. */
    public List<PartitionId> dependents(PartitionId id) {
        Period period = id.period();
        List<PartitionId> dependents = new ArrayList<>();
        for (Use use : uses.getOrDefault(id.dataset(), List.of())) {
            // The input's window, seen from the other side.
            LocalDateTime from = period.start().minus(use.input().after(), period.grain().unit());
            LocalDateTime to = period.start().plus(use.input().before() + 1L, period.grain().unit());
            Period last = Period.containing(use.consumer().grain(), to.minusNanos(1));
            Period.containing(use.consumer().grain(), from).to(last)
                    .filter(candidate -> candidate.compareTo(use.consumer().firstPeriod()) >= 0)
                    .filter(candidate -> periods(use.input(), candidate).contains(period))
                    .forEach(candidate -> dependents.add(new PartitionId(use.consumer().id(), candidate)));
        }
        return dependents.stream().distinct().toList();
    }

    /** Leaves out what is older than the input itself. Otherwise the first periods would wait for ever. */
    private List<Period> periods(Input input, Period output) {
        Dataset source = datasets.get(input.dataset());
        return output.overlapping(source.grain(), input.before(), input.after()).stream()
                .filter(period -> period.compareTo(source.firstPeriod()) >= 0).toList();
    }

    private void validate(Dataset dataset) {
        String id = dataset.id();
        require(id != null && ID.matcher(id).matches(), "%s is not a table name like ads.clicks", id);
        require(dataset.owner() != null && !dataset.owner().isBlank(), "%s has no owner", id);
        require(dataset.grain() != null, "%s has no grain", id);
        require(matches(COLUMN, dataset.timeColumn()), "%s has no valid time column", id);
        require(dataset.readyWithinMinutes() > 0, "%s must be ready within a minute or more", id);
        require(dataset.startFrom() != null, "%s has no start date", id);
        dataset.checks().forEach(check -> require(isValid(check), "%s has an invalid check: %s %s", id, check.kind(), check.of()));
        if (dataset.isBuiltHere()) {
            Build build = dataset.build();
            require(matches(JAR, build.jar()), "%s has no valid jar, like s3://bucket/jobs.jar", id);
            require(matches(CLASS, build.mainClass()), "%s has no valid main class", id);
            require(build.vcpu() >= SMALLEST_JOB, "%s needs at least %d vCPU, for a driver and an executor", id, SMALLEST_JOB);
            require(build.maxAttempts() > 0 && build.timeoutMinutes() > 0, "%s needs an attempt and a timeout", id);
            require(!build.inputs().isEmpty(), "%s is built from nothing", id);
            for (Input input : build.inputs()) {
                require(datasets.containsKey(input.dataset()), "%s needs %s, which does not exist", id, input.dataset());
                require(!periods(input, dataset.firstPeriod()).isEmpty(), "%s has a period for which there is none of %s", id,
                        input.dataset());
            }
        }
    }

    private static boolean isValid(Check check) {
        if (check.kind() == null || check.of() == null || check.of().isBlank()) {
            return false;
        }
        return switch (check.kind()) {
            case NOT_NULL -> matches(COLUMN, check.of());
            case UNIQUE -> Arrays.stream(check.of().split(", *")).allMatch(column -> matches(COLUMN, column));
            case ALWAYS -> !check.of().contains(";") && !check.of().contains("--") && !check.of().contains("/*");
            case STEADY_ROWS -> check.of().matches("[1-9][0-9]{0,2}");
        };
    }

    private static boolean matches(Pattern pattern, String text) {
        return text != null && pattern.matcher(text).matches();
    }

    private void refuseCycles(String id, List<String> path, Set<String> done) {
        if (done.contains(id)) {
            return;
        }
        require(!path.contains(id), "%s is built from itself, through %s", id, path);
        path.add(id);
        uses.getOrDefault(id, List.of()).forEach(use -> refuseCycles(use.consumer().id(), path, done));
        path.remove(path.size() - 1);
        done.add(id);
    }

    private static void require(boolean condition, String message, Object... arguments) {
        if (!condition) {
            throw new IllegalArgumentException(message.formatted(arguments) + ".");
        }
    }
}
