package io.github.yasaswinivardhireddy.headgate.port;

import io.github.yasaswinivardhireddy.headgate.model.Partition;
import io.github.yasaswinivardhireddy.headgate.model.PartitionId;
import io.github.yasaswinivardhireddy.headgate.model.Period;
import java.time.Duration;
import java.time.Instant;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/**
 * The state of all partitions, shared by every instance. Reading by id always returns the latest state. {@code queued} and
 * {@code due} may lag behind, so what they return must be saved before anyone acts on it.
 */
public interface Store {

    Optional<Partition> find(PartitionId id);

    /** Leaves out the ones that nothing is stored about. */
    Map<PartitionId, Partition> find(Collection<PartitionId> ids);

    List<Partition> find(String dataset, Period from, Period to);

    /**
     * Saves the partition and changes the capacity in use, or does neither.
     *
     * @throws Conflict when someone else saved it since it was read
     * @throws Full     when the capacity is not free any more
     */
    Partition save(Partition partition, Capacity capacity);

    default Partition save(Partition partition) {
        return save(partition, Capacity.UNCHANGED);
    }

    /** What waits in a lane, the most urgent first. */
    List<Partition> queued(String lane, int limit);

    /** Partitions whose {@code lookAt} has passed. */
    List<Partition> due(Instant now, int limit);

    /** vCPU in use, by lane. */
    Map<String, Integer> capacityInUse();

    /** The partition that an EMR job run or an Athena query works on. */
    Optional<PartitionId> findByWork(String jobRunOrQuery);

    /** Makes this instance the leader, or extends its term. False while another one leads. */
    boolean lead(String instance, Duration term);

    /** @param limit most vCPU that may be in use afterwards. Only matters when {@code vcpu} is positive */
    record Capacity(String lane, int vcpu, int limit) {

        public static final Capacity UNCHANGED = new Capacity(null, 0, 0);

        public static Capacity reserve(String lane, int vcpu, int limit) {
            return new Capacity(lane, vcpu, limit);
        }

        public static Capacity release(String lane, int vcpu) {
            return new Capacity(lane, -vcpu, Integer.MAX_VALUE);
        }
    }

    class Conflict extends RuntimeException {
        public Conflict(PartitionId id) {
            super(id + " was changed by someone else", null, false, false);
        }
    }

    class Full extends RuntimeException {
        public Full() {
            super("no capacity left", null, false, false);
        }
    }
}
