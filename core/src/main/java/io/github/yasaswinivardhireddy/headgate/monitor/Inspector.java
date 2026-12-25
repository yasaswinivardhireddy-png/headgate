package io.github.yasaswinivardhireddy.headgate.monitor;

import io.github.yasaswinivardhireddy.headgate.model.Catalog;
import io.github.yasaswinivardhireddy.headgate.model.Dataset;
import io.github.yasaswinivardhireddy.headgate.model.Partition;
import io.github.yasaswinivardhireddy.headgate.model.PartitionId;
import io.github.yasaswinivardhireddy.headgate.model.Period;
import io.github.yasaswinivardhireddy.headgate.model.State;
import io.github.yasaswinivardhireddy.headgate.monitor.Health.Late;
import io.github.yasaswinivardhireddy.headgate.port.Store;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.function.Function;
import java.util.function.Predicate;
import java.util.function.Supplier;
import java.util.stream.Collectors;

/** Finds out how healthy a dataset is, from what is stored about its periods. */
public final class Inspector {

    private static final Duration WINDOW = Duration.ofDays(7);
    private static final long SMALL_FILE = 64L << 20;
    private static final int MOST_CAUSES = 20;

    private final Supplier<Catalog> catalog;
    private final Store store;
    private final Clock clock;

    public Inspector(Supplier<Catalog> catalog, Store store, Clock clock) {
        this.catalog = catalog;
        this.store = store;
        this.clock = clock;
    }

    public Health inspect(Dataset dataset) {
        Instant now = clock.instant();
        Period newest = Period.lastComplete(dataset.grain(), now.minus(Duration.ofMinutes(dataset.readyWithinMinutes())));
        Period oldest = Period.lastComplete(dataset.grain(), now.minus(WINDOW)).plus(1);
        Period first = oldest.compareTo(dataset.firstPeriod()) < 0 ? dataset.firstPeriod() : oldest;

        Map<Period, Partition> stored = store.find(dataset.id(), first, newest).stream()
                .collect(Collectors.toMap(partition -> partition.id().period(), Function.identity()));
        List<Partition> due = first.to(newest).map(period ->
                stored.getOrDefault(period, Partition.unknown(new PartitionId(dataset.id(), period)))).toList();
        List<Partition> arrived = due.stream().filter(partition -> partition.state() != State.WAITING).toList();
        List<Partition> readable = due.stream().filter(Partition::isAvailable).toList();
        Catalog all = catalog.get();
        List<Late> late = due.stream().filter(partition -> !partition.isAvailable()).limit(MOST_CAUSES)
                .map(partition -> new Late(partition.id().period().toString(), dataset.due(partition.id().period()),
                        cause(all, partition))).toList();
        return new Health(dataset.id(), dataset.owner(), due.size(),
                share(due, partition -> partition.isAvailable() && !partition.firstAt().isAfter(dataset.due(partition.id().period()))),
                share(arrived, partition -> partition.state() != State.BLOCKED && partition.state() != State.FAILED),
                share(readable, partition -> partition.files() <= 1 + partition.bytes() / SMALL_FILE), late);
    }

    /** Follows missing inputs upstream until one of them is not just waiting for another. */
    private String cause(Catalog all, Partition partition) {
        PartitionId id = partition.id();
        return switch (partition.state()) {
            case BLOCKED -> id + " failed its checks. " + String.join(". ", partition.problems());
            case FAILED -> id + " could not be built. " + String.join(". ", partition.problems());
            case QUEUED -> id + " waits for capacity.";
            case STARTING, RUNNING -> id + " is being built.";
            case CHECKING -> id + " is being checked.";
            case WAITING, AVAILABLE -> {
                Dataset dataset = all.find(id.dataset()).orElseThrow();
                if (!dataset.isBuiltHere()) {
                    yield id + " has not arrived from " + dataset.owner() + ".";
                }
                List<PartitionId> inputs = all.inputs(id);
                Map<PartitionId, Partition> stored = store.find(inputs);
                yield inputs.stream().map(input -> stored.getOrDefault(input, Partition.unknown(input)))
                        .filter(input -> !input.isAvailable()).findFirst().map(input -> cause(all, input))
                        .orElse(id + " is about to be queued.");
            }
        };
    }

    private static double share(List<Partition> all, Predicate<Partition> condition) {
        return all.isEmpty() ? 1 : (double) all.stream().filter(condition).count() / all.size();
    }
}
