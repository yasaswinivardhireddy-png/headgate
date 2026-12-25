package io.github.yasaswinivardhireddy.headgate.control;

import io.github.yasaswinivardhireddy.headgate.model.Catalog;
import io.github.yasaswinivardhireddy.headgate.model.Partition;
import io.github.yasaswinivardhireddy.headgate.model.PartitionId;
import io.github.yasaswinivardhireddy.headgate.model.State;
import io.github.yasaswinivardhireddy.headgate.port.Hints;
import io.github.yasaswinivardhireddy.headgate.port.Store;
import io.github.yasaswinivardhireddy.headgate.port.Store.Capacity;
import java.time.Clock;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Supplier;

/**
 * Starts queued builds when there is capacity, and wakes up partitions that nobody has looked at for too long. Any number of
 * instances may do this at once without starting anything twice. That one of them leads only saves work.
 */
public final class Dispatcher {

    public static final String BACKFILL = "backfill";
    private static final int WINDOW = 50;
    private static final int SWEEP = 200;

    private final String instance;
    private final Supplier<Catalog> catalog;
    private final Store store;
    private final Hints hints;
    private final int limit;
    private final Timing timing;
    private final Clock clock;

    /** @param limit vCPU that all jobs together may use */
    public Dispatcher(String instance, Supplier<Catalog> catalog, Store store, Hints hints, int limit, Timing timing,
                      Clock clock) {
        this.instance = instance;
        this.catalog = catalog;
        this.store = store;
        this.hints = hints;
        this.limit = limit;
        this.timing = timing;
        this.clock = clock;
    }

    public boolean leads() {
        return store.lead(instance, timing.term());
    }

    /** Reserves capacity for the next builds and returns them. The controller then hands them to EMR. */
    public List<PartitionId> dispatch() {
        Map<String, List<Partition>> lanes = new HashMap<>();
        List<String> names = new ArrayList<>(catalog.get().owners());
        names.add(BACKFILL);
        for (String lane : names) {
            List<Partition> queue = store.queued(lane, WINDOW);
            if (!queue.isEmpty()) {
                lanes.put(lane, queue);
            }
        }
        if (lanes.isEmpty()) {
            return List.of();
        }
        Instant now = clock.instant();
        List<PartitionId> started = new ArrayList<>();
        for (Partition next : FairShare.pick(lanes, store.capacityInUse(), limit, timing.patience(), now)) {
            try {
                store.save(next.with(d -> {
                    d.state = State.STARTING;
                    d.build++;
                    d.attempt++;
                    d.startedAt = now;
                    d.jobRun = null;
                    d.staged = null;
                    d.query = null;
                    d.queries = 0;
                    d.accepted = false;
                    d.lookAt = now.plus(timing.start());
                }), Capacity.reserve(next.lane(), next.vcpu(), limit));
                started.add(next.id());
            } catch (Store.Conflict e) {
                // Its inputs changed, or another leader took it. The next round sees the new state.
            } catch (Store.Full e) {
                break;
            }
        }
        return started;
    }

    /** Sends a hint for everything that is overdue: after lost events, crashes, and changes that were not announced. */
    public int sweep() {
        Instant now = clock.instant();
        List<PartitionId> overdue = new ArrayList<>();
        for (Partition partition : store.due(now, SWEEP)) {
            try {
                store.save(partition.with(d -> d.lookAt = now.plus(timing.of(d.state))));
                overdue.add(partition.id());
            } catch (Store.Conflict e) {
                // Someone is looking at it right now.
            }
        }
        if (!overdue.isEmpty()) {
            hints.send(overdue);
        }
        return overdue.size();
    }
}
