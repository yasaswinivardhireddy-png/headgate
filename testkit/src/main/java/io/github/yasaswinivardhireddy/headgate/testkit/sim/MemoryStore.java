package io.github.yasaswinivardhireddy.headgate.testkit.sim;

import io.github.yasaswinivardhireddy.headgate.model.Partition;
import io.github.yasaswinivardhireddy.headgate.model.PartitionId;
import io.github.yasaswinivardhireddy.headgate.model.Period;
import io.github.yasaswinivardhireddy.headgate.model.State;
import io.github.yasaswinivardhireddy.headgate.port.Store;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.Collection;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.TreeMap;
import java.util.stream.Collectors;
import java.util.stream.Stream;

/** A store in memory with the guarantees of DynamoDB, and with an index that can lag behind like a real one. */
public final class MemoryStore implements Store {

    private final Clock clock;
    private final Map<PartitionId, Partition> partitions = new HashMap<>();
    private final Map<PartitionId, Partition> pending = new HashMap<>();
    private final Map<PartitionId, Partition> index = new HashMap<>();
    private final Map<String, Integer> inUse = new TreeMap<>();
    private final Map<String, PartitionId> work = new HashMap<>();
    private String leader;
    private Instant leaderUntil = Instant.MIN;
    private boolean isIndexLagging;

    public MemoryStore(Clock clock) {
        this.clock = clock;
    }

    /** While true, {@code queued} and {@code due} keep returning what they knew before. */
    public void setIndexLagging(boolean lagging) {
        isIndexLagging = lagging;
        if (!lagging) {
            index.clear();
            index.putAll(pending);
        }
    }

    /** The partitions that wait for something. */
    Collection<Partition> pending() {
        return pending.values();
    }

    public Collection<Partition> all() {
        return partitions.values();
    }

    @Override
    public Optional<Partition> find(PartitionId id) {
        return Optional.ofNullable(partitions.get(id));
    }

    @Override
    public Map<PartitionId, Partition> find(Collection<PartitionId> ids) {
        return ids.stream().filter(partitions::containsKey).collect(Collectors.toMap(id -> id, partitions::get));
    }

    @Override
    public List<Partition> find(String dataset, Period from, Period to) {
        return partitions.values().stream()
                .filter(p -> p.id().dataset().equals(dataset))
                .filter(p -> p.id().period().compareTo(from) >= 0 && p.id().period().compareTo(to) <= 0)
                .sorted(Comparator.comparing(p -> p.id().period())).toList();
    }

    @Override
    public Partition save(Partition partition, Capacity capacity) {
        Partition stored = partitions.get(partition.id());
        if ((stored == null ? 0 : stored.revision()) != partition.revision()) {
            throw new Conflict(partition.id());
        }
        int total = inUse.values().stream().mapToInt(Integer::intValue).sum();
        if (capacity.vcpu() > 0 && total + capacity.vcpu() > capacity.limit()) {
            throw new Full();
        }
        if (capacity.vcpu() != 0) {
            inUse.merge(capacity.lane(), capacity.vcpu(), Integer::sum);
        }
        Partition saved = partition.withRevision(partition.revision() + 1);
        partitions.put(saved.id(), saved);
        if (saved.state() == State.QUEUED || saved.lookAt() != null) {
            pending.put(saved.id(), saved);
        } else {
            pending.remove(saved.id());
        }
        setIndexLagging(isIndexLagging);
        Stream.of(saved.jobRun(), saved.query()).filter(id -> id != null).forEach(id -> work.put(id, saved.id()));
        return saved;
    }

    @Override
    public List<Partition> queued(String lane, int limit) {
        return index.values().stream().filter(p -> p.state() == State.QUEUED && p.lane().equals(lane))
                .sorted(Comparator.comparing(Partition::dueAt).thenComparing(p -> p.id().toString())).limit(limit).toList();
    }

    @Override
    public List<Partition> due(Instant now, int limit) {
        return index.values().stream().filter(p -> p.state() != State.QUEUED && p.lookAt() != null && !p.lookAt().isAfter(now))
                .sorted(Comparator.comparing(Partition::lookAt).thenComparing(p -> p.id().toString())).limit(limit).toList();
    }

    @Override
    public Map<String, Integer> capacityInUse() {
        return new TreeMap<>(inUse);
    }

    @Override
    public Optional<PartitionId> findByWork(String jobRunOrQuery) {
        return Optional.ofNullable(work.get(jobRunOrQuery));
    }

    @Override
    public boolean lead(String instance, Duration term) {
        Instant now = clock.instant();
        if (instance.equals(leader) || leaderUntil.isBefore(now)) {
            leader = instance;
            leaderUntil = now.plus(term);
        }
        return instance.equals(leader);
    }
}
