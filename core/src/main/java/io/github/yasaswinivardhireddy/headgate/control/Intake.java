package io.github.yasaswinivardhireddy.headgate.control;

import io.github.yasaswinivardhireddy.headgate.model.Dataset;
import io.github.yasaswinivardhireddy.headgate.model.Partition;
import io.github.yasaswinivardhireddy.headgate.model.PartitionId;
import io.github.yasaswinivardhireddy.headgate.model.State;
import io.github.yasaswinivardhireddy.headgate.port.Hints;
import io.github.yasaswinivardhireddy.headgate.port.Lake;
import io.github.yasaswinivardhireddy.headgate.port.Store;
import java.time.Clock;
import java.util.List;

/** Takes in what people and producers ask for. The controller does the work. */
public final class Intake {

    private final Store store;
    private final Hints hints;
    private final Lake lake;
    private final Timing timing;
    private final Clock clock;

    public Intake(Store store, Hints hints, Lake lake, Timing timing, Clock clock) {
        this.store = store;
        this.hints = hints;
        this.lake = lake;
        this.timing = timing;
        this.clock = clock;
    }

    /**
     * A producer finished a period of a dataset that is not built here. Saying so twice counts once, unless the first time did
     * not end well. Then the data is checked again.
     *
     * <p>The table is asked for its newest snapshot after the partition was read. So when two calls overtake each other, the
     * slower one fails to save, asks again, and never brings back older data.
     */
    public Partition arrived(Dataset dataset, PartitionId id) {
        while (true) {
            Partition now = store.find(id).orElseGet(() -> Partition.unknown(id));
            String snapshot = lake.current(dataset.id())
                    .orElseThrow(() -> new IllegalStateException(dataset.id() + " is still empty."));
            boolean hasEndedBadly = now.state() == State.BLOCKED || now.state() == State.FAILED;
            if (snapshot.equals(now.staged()) && !hasEndedBadly) {
                return now;
            }
            try {
                Partition saved = store.save(now.with(d -> {
                    d.state = State.CHECKING;
                    d.staged = snapshot;
                    d.build++;
                    d.query = null;
                    d.queries = 0;
                    d.accepted = false;
                    d.dueAt = dataset.due(id.period());
                    d.lookAt = clock.instant().plus(timing.announce());
                }));
                hints.send(List.of(id));
                return saved;
            } catch (Store.Conflict e) {
                // The controller is looking at the previous arrival. Try again on top of that.
            }
        }
    }

    /** Publishes a blocked partition as it is, for example when a holiday explains the unusual number of rows. */
    public Partition accept(PartitionId id) {
        while (true) {
            Partition now = store.find(id).orElseGet(() -> Partition.unknown(id));
            if (now.state() != State.BLOCKED) {
                throw new IllegalStateException(id + " is not blocked, but " + now.state() + ".");
            }
            try {
                Partition saved = store.save(now.with(d -> {
                    d.state = State.CHECKING;
                    d.accepted = true;
                    d.lookAt = clock.instant().plus(timing.announce());
                }));
                hints.send(List.of(id));
                return saved;
            } catch (Store.Conflict e) {
                // It changed in the meantime. See whether it is still blocked.
            }
        }
    }

    /** Builds a partition again although its inputs are the same, for example after a fix in the job. */
    public Partition rebuild(PartitionId id) {
        while (true) {
            Partition now = store.find(id).orElseGet(() -> Partition.unknown(id));
            try {
                Partition saved = store.save(now.with(d -> {
                    d.forced = true;
                    d.lookAt = d.lookAt == null ? clock.instant().plus(timing.announce()) : d.lookAt;
                }));
                hints.send(List.of(id));
                return saved;
            } catch (Store.Conflict e) {
                // It changed in the meantime. Ask again.
            }
        }
    }
}
