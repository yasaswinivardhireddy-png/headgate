package io.github.yasaswinivardhireddy.headgate.testkit.sim;

import io.github.yasaswinivardhireddy.headgate.model.Dataset;
import io.github.yasaswinivardhireddy.headgate.model.PartitionId;
import io.github.yasaswinivardhireddy.headgate.model.Period;
import io.github.yasaswinivardhireddy.headgate.port.Lake;
import java.util.HashMap;
import java.util.Map;
import java.util.NavigableMap;
import java.util.Optional;
import java.util.TreeMap;

/** Iceberg tables in memory. As in Iceberg, a snapshot shows a whole table as it was at some moment. */
public final class MemoryLake implements Lake {

    /** A number that stands for all rows of a partition. */
    record Content(long value, boolean isBad) {
    }

    private record Staged(PartitionId id, String snapshot, long parent, Content content) {
    }

    private final Map<PartitionId, NavigableMap<Long, Content>> history = new HashMap<>();
    private final Map<String, Long> current = new HashMap<>();
    private final Map<String, Staged> stagedByToken = new HashMap<>();
    private final Map<String, Staged> stagedBySnapshot = new HashMap<>();
    private final Map<String, Long> published = new HashMap<>();
    private final Map<PartitionId, Integer> timesPublished = new HashMap<>();
    private long lastSnapshot = 1000;

    /** What a producer from outside does: it writes directly where everyone can see it. */
    long write(PartitionId id, long value, boolean isBad) {
        return commit(id, new Content(value, isBad));
    }

    /** What a job does: it writes a snapshot that readers cannot see yet. */
    void stage(PartitionId id, String token, long value, boolean isBad) {
        long parent = current.getOrDefault(id.dataset(), 0L);
        Staged staged = new Staged(id, Long.toString(++lastSnapshot), parent, new Content(value, isBad));
        stagedByToken.put(token, staged);
        stagedBySnapshot.put(staged.snapshot(), staged);
    }

    /** A partition as it was in a snapshot. */
    Content read(PartitionId id, String snapshot) {
        Staged staged = stagedBySnapshot.get(snapshot);
        if (staged != null && staged.id().equals(id)) {
            return staged.content();
        }
        return history.get(id).floorEntry(Long.parseLong(snapshot)).getValue();
    }

    Optional<Long> visible(PartitionId id) {
        return Optional.ofNullable(history.get(id)).map(versions -> versions.lastEntry().getValue().value());
    }

    boolean isPublished(String token) {
        return published.containsKey(token);
    }

    int timesPublished(PartitionId id) {
        return timesPublished.getOrDefault(id, 0);
    }

    @Override
    public Optional<String> current(String dataset) {
        return Optional.ofNullable(current.get(dataset)).map(String::valueOf);
    }

    @Override
    public Optional<String> staged(String dataset, String token) {
        return Optional.ofNullable(stagedByToken.get(token)).map(Staged::snapshot);
    }

    @Override
    public Published publish(Dataset dataset, Period period, String token) {
        Staged staged = stagedByToken.get(token);
        if (staged == null || !staged.id().equals(new PartitionId(dataset.id(), period)) || staged.content().isBad()) {
            throw new AssertionError("%s/%s must not be published from %s".formatted(dataset.id(), period, staged));
        }
        if (!published.containsKey(token)) {
            if (history.containsKey(staged.id()) && history.get(staged.id()).lastKey() > staged.parent()) {
                throw new Outdated(staged.id() + " was changed after the job read it"); // The rule of cherry-picking in Iceberg.
            }
            published.put(token, commit(staged.id(), staged.content()));
            timesPublished.merge(staged.id(), 1, Integer::sum);
        }
        return describe(dataset, period, published.get(token).toString());
    }

    @Override
    public Published describe(Dataset dataset, Period period, String snapshot) {
        return new Published(snapshot, 1000, 100_000_000, 1);
    }

    private long commit(PartitionId id, Content content) {
        history.computeIfAbsent(id, key -> new TreeMap<>()).put(++lastSnapshot, content);
        current.put(id.dataset(), lastSnapshot);
        return lastSnapshot;
    }
}
