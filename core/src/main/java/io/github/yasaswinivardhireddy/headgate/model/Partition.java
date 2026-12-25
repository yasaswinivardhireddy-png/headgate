package io.github.yasaswinivardhireddy.headgate.model;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Instant;
import java.util.Collections;
import java.util.HexFormat;
import java.util.List;
import java.util.SortedMap;
import java.util.TreeMap;
import java.util.function.Consumer;

/**
 * Everything stored about a partition: the version that readers see, and the work on the next one.
 *
 * @param revision     counts changes to this record, so that two writers cannot overwrite each other
 * @param version      how often the partition has been published, 0 for never
 * @param firstAt      when the first version was published, which decides whether it was on time
 * @param snapshot     Iceberg snapshot of the published version
 * @param builtFrom    inputs of the published version, each as {@code version@snapshot}
 * @param build        number of the current or last build. Every build has its own token
 * @param attempt      how often a job was started for the current inputs
 * @param buildingFrom inputs of the current or last build
 * @param lane         queue it waits in: the owner's, or the one for backfills
 * @param vcpu         capacity the current build needs
 * @param staged       snapshot that waits for its checks
 * @param accepted     someone decided that failed checks do not matter this time
 * @param forced       build even though the inputs have not changed
 * @param announce     dependents have yet to be told about the last change
 * @param dueAt        when the current build should be finished
 * @param lookAt       when to look again in case an event got lost, or null when nothing is pending
 */
public record Partition(PartitionId id, long revision, State state,
                        long version, Instant firstAt, String snapshot, Instant publishedAt, long rows, long bytes, int files,
                        SortedMap<String, String> builtFrom,
                        int build, int attempt, SortedMap<String, String> buildingFrom, String lane, int vcpu,
                        String jobRun, String staged, String query, int queries, boolean accepted, boolean forced,
                        Instant dueAt, Instant queuedAt, Instant notBefore, Instant startedAt, int buildSeconds,
                        boolean announce, Instant lookAt, List<String> problems) {

    public Partition {
        builtFrom = Collections.unmodifiableSortedMap(new TreeMap<>(builtFrom));
        buildingFrom = Collections.unmodifiableSortedMap(new TreeMap<>(buildingFrom));
        problems = List.copyOf(problems);
    }

    /** A partition that nothing is stored about. */
    public static Partition unknown(PartitionId id) {
        return new Partition(id, 0, State.WAITING, 0, null, null, null, 0, 0, 0, new TreeMap<>(), 0, 0, new TreeMap<>(), null, 0,
                null, null, null, 0, false, false, null, null, null, null, 0, false, null, List.of());
    }

    public boolean isAvailable() {
        return version > 0;
    }

    /** What a partition built from this one remembers about it. */
    public String versionAndSnapshot() {
        return version + "@" + (snapshot == null ? "" : snapshot);
    }

    /**
     * Identifies the current build everywhere: EMR and Athena use it to ignore repeated requests, and Iceberg to find the
     * staged snapshot. So any step can be repeated after a crash.
     */
    public String token() {
        try {
            byte[] hash = MessageDigest.getInstance("SHA-256").digest((id + "#" + build).getBytes(StandardCharsets.UTF_8));
            return "hg-" + HexFormat.of().formatHex(hash, 0, 20);
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }

    public Partition with(Consumer<Draft> change) {
        Draft draft = new Draft(this);
        change.accept(draft);
        return draft.toPartition(id, revision);
    }

    public Partition withRevision(long newRevision) {
        return new Draft(this).toPartition(id, newRevision);
    }

    /** A copy that can be edited. */
    public static final class Draft {
        public State state;
        public long version;
        public Instant firstAt;
        public String snapshot;
        public Instant publishedAt;
        public long rows;
        public long bytes;
        public int files;
        public SortedMap<String, String> builtFrom;
        public int build;
        public int attempt;
        public SortedMap<String, String> buildingFrom;
        public String lane;
        public int vcpu;
        public String jobRun;
        public String staged;
        public String query;
        public int queries;
        public boolean accepted;
        public boolean forced;
        public Instant dueAt;
        public Instant queuedAt;
        public Instant notBefore;
        public Instant startedAt;
        public int buildSeconds;
        public boolean announce;
        public Instant lookAt;
        public List<String> problems;

        private Draft(Partition from) {
            state = from.state;
            version = from.version;
            firstAt = from.firstAt;
            snapshot = from.snapshot;
            publishedAt = from.publishedAt;
            rows = from.rows;
            bytes = from.bytes;
            files = from.files;
            builtFrom = from.builtFrom;
            build = from.build;
            attempt = from.attempt;
            buildingFrom = from.buildingFrom;
            lane = from.lane;
            vcpu = from.vcpu;
            jobRun = from.jobRun;
            staged = from.staged;
            query = from.query;
            queries = from.queries;
            accepted = from.accepted;
            forced = from.forced;
            dueAt = from.dueAt;
            queuedAt = from.queuedAt;
            notBefore = from.notBefore;
            startedAt = from.startedAt;
            buildSeconds = from.buildSeconds;
            announce = from.announce;
            lookAt = from.lookAt;
            problems = from.problems;
        }

        private Partition toPartition(PartitionId id, long revision) {
            return new Partition(id, revision, state, version, firstAt, snapshot, publishedAt, rows, bytes, files, builtFrom,
                    build, attempt, buildingFrom, lane, vcpu, jobRun, staged, query, queries, accepted, forced, dueAt, queuedAt,
                    notBefore, startedAt, buildSeconds, announce, lookAt, problems);
        }
    }
}
