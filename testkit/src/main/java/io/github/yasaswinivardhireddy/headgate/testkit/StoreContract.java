package io.github.yasaswinivardhireddy.headgate.testkit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.yasaswinivardhireddy.headgate.model.Partition;
import io.github.yasaswinivardhireddy.headgate.model.PartitionId;
import io.github.yasaswinivardhireddy.headgate.model.Period;
import io.github.yasaswinivardhireddy.headgate.model.State;
import io.github.yasaswinivardhireddy.headgate.port.Store;
import io.github.yasaswinivardhireddy.headgate.port.Store.Capacity;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.IntStream;
import org.junit.jupiter.api.Test;

/**
 * What the controller relies on. The store of the simulator and the one on DynamoDB both have to pass this, so the simulation
 * says something about the real one.
 */
public abstract class StoreContract {

    private static final Instant NOON = Instant.parse("2026-12-24T12:00:00Z");

    private final String dataset = "test.d" + UUID.randomUUID().toString().substring(0, 8);

    /** An empty store, or one in which {@link #dataset} is unused and no capacity is in use. */
    protected abstract Store store();

    private PartitionId id(String period) {
        return new PartitionId(dataset, Period.parse(period));
    }

    private Partition queued(String period, String lane, Instant due) {
        return Partition.unknown(id(period)).with(d -> {
            d.state = State.QUEUED;
            d.lane = lane;
            d.vcpu = 8;
            d.dueAt = due;
        });
    }

    @Test
    void returnsWhatWasSaved() {
        Partition partition = Partition.unknown(id("2026-12-24T05")).with(d -> {
            d.state = State.RUNNING;
            d.version = 2;
            d.snapshot = "8888888888888888888";
            d.firstAt = NOON.minusSeconds(60);
            d.publishedAt = NOON;
            d.rows = 5_000_000_000L;
            d.bytes = 1L << 40;
            d.files = 4096;
            d.builtFrom = new TreeMap<>(Map.of("ads.clicks/2026-12-24T05", "1@77"));
            d.jobRun = "run-" + dataset;
            d.problems = List.of("at is never null: not for 3 of 5 rows");
            d.lookAt = NOON.plusMillis(1);
        });
        Partition saved = store().save(partition);

        assertThat(saved.revision()).isEqualTo(1);
        assertThat(store().find(partition.id())).contains(saved);
        assertThat(store().find(List.of(partition.id(), id("2026-12-24T06")))).containsOnlyKeys(partition.id());
        assertThat(store().findByWork("run-" + dataset)).contains(partition.id());
        assertThat(store().findByWork("unknown")).isEmpty();
    }

    @Test
    void findsManyAtOnceAndByPeriod() {
        List<PartitionId> ids = Period.parse("2026-12-01T00").to(Period.parse("2026-12-06T23"))
                .map(period -> new PartitionId(dataset, period)).toList();
        ids.forEach(id -> store().save(Partition.unknown(id)));

        assertThat(store().find(ids)).hasSize(144);
        assertThat(store().find(dataset, Period.parse("2026-12-02T22"), Period.parse("2026-12-03T01")))
                .extracting(partition -> partition.id().period().toString())
                .containsExactly("2026-12-02T22", "2026-12-02T23", "2026-12-03T00", "2026-12-03T01");
        assertThat(store().find(dataset, Period.parse("2026-12-03T01"), Period.parse("2026-12-02T22"))).isEmpty();
    }

    @Test
    void refusesToOverwriteWhatSomeoneElseSaved() {
        Partition first = store().save(Partition.unknown(id("2026-12-24")));

        assertThatThrownBy(() -> store().save(Partition.unknown(id("2026-12-24")))).isInstanceOf(Store.Conflict.class);
        store().save(first);
        assertThatThrownBy(() -> store().save(first)).isInstanceOf(Store.Conflict.class);
        assertThatThrownBy(() -> store().save(first, Capacity.reserve("a", 8, 100))).isInstanceOf(Store.Conflict.class);
        assertThat(store().capacityInUse().getOrDefault("a", 0)).isZero();
    }

    @Test
    void countsCapacityTogetherWithThePartition() {
        Partition first = store().save(queued("2026-12-24", "a", NOON), Capacity.reserve("a", 60, 100));
        Partition second = store().save(queued("2026-12-25", "b", NOON), Capacity.reserve("b", 40, 100));
        assertThatThrownBy(() -> store().save(queued("2026-12-26", "a", NOON), Capacity.reserve("a", 8, 100)))
                .isInstanceOf(Store.Full.class);

        assertThat(store().find(id("2026-12-26"))).isEmpty();
        assertThat(store().capacityInUse()).containsEntry("a", 60).containsEntry("b", 40);

        store().save(first, Capacity.release("a", 60));
        store().save(second, Capacity.release("b", 40));
        assertThat(store().capacityInUse()).containsEntry("a", 0).containsEntry("b", 0);
    }

    @Test
    void neverGivesOutMoreCapacityThanThereIs() {
        AtomicInteger full = new AtomicInteger();
        List<Partition> started = IntStream.range(0, 24).parallel().mapToObj(hour -> {
            try {
                return store().save(queued("2026-12-24T%02d".formatted(hour), "c", NOON), Capacity.reserve("c", 8, 100));
            } catch (Store.Full e) {
                full.incrementAndGet();
                return null;
            }
        }).filter(partition -> partition != null).toList();

        assertThat(started).hasSize(12);
        assertThat(full).hasValue(12);
        assertThat(store().capacityInUse()).containsEntry("c", 96);
        started.parallelStream().forEach(partition -> store().save(partition, Capacity.release("c", 8)));
        assertThat(store().capacityInUse()).containsEntry("c", 0);
    }

    @Test
    void listsWhatIsQueuedByUrgency() {
        store().save(queued("2026-12-24", dataset, NOON.plusSeconds(20)));
        Partition urgent = store().save(queued("2026-12-25", dataset, NOON.plusSeconds(10)));
        store().save(queued("2026-12-26", dataset, NOON.plusSeconds(30)));

        assertThat(store().queued(dataset, 2)).extracting(partition -> partition.id().toString())
                .containsExactly(dataset + "/2026-12-25", dataset + "/2026-12-24");
        store().save(urgent.with(d -> d.state = State.STARTING));
        assertThat(store().queued(dataset, 5)).hasSize(2);
    }

    @Test
    void listsWhatIsOverdue() {
        Instant past = Instant.parse("2001-01-01T00:00:00Z"); // Earlier than anything in the other tests.
        Partition overdue = store().save(Partition.unknown(id("2026-12-24")).with(d -> {
            d.state = State.CHECKING;
            d.lookAt = past.plusMillis(500);
        }));

        assertThat(store().due(past, 10)).isEmpty();
        assertThat(store().due(past.plusSeconds(1), 10)).extracting(Partition::id).containsExactly(overdue.id());
        store().save(overdue.with(d -> d.lookAt = null));
        assertThat(store().due(past.plusSeconds(1), 10)).isEmpty();
    }

    @Test
    void hasOneLeaderAtATime() throws InterruptedException {
        assertThat(store().lead("one", Duration.ofMillis(300))).isTrue();
        assertThat(store().lead("two", Duration.ofMillis(300))).isFalse();
        assertThat(store().lead("one", Duration.ofMillis(300))).isTrue();
        Thread.sleep(400);
        assertThat(store().lead("two", Duration.ofMillis(300))).isTrue();
        assertThat(store().lead("one", Duration.ofMillis(300))).isFalse();
    }
}
