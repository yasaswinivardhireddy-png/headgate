package io.github.yasaswinivardhireddy.headgate.control;

import io.github.yasaswinivardhireddy.headgate.model.Partition;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.Deque;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

/**
 * Decides what starts next. The team that uses the least capacity goes first, and within a team the build that is due
 * first. Backfills get what is left over, and no more than half unless a single one needs more.
 */
final class FairShare {

    private FairShare() {
    }

    static List<Partition> pick(Map<String, List<Partition>> lanes, Map<String, Integer> capacityInUse, int limit,
                                Duration patience, Instant now) {
        Map<String, Integer> inUse = new HashMap<>(capacityInUse);
        int free = limit - inUse.values().stream().mapToInt(Integer::intValue).sum();
        List<Partition> picked = new ArrayList<>();
        Map<String, Deque<Partition>> waiting = new TreeMap<>();
        lanes.forEach((lane, queue) -> {
            Deque<Partition> ready = new ArrayDeque<>(queue.stream().filter(next -> isReady(next, limit, now)).toList());
            if (!ready.isEmpty()) {
                waiting.put(lane, ready);
            }
        });
        Deque<Partition> backfills = waiting.remove(Dispatcher.BACKFILL);

        while (!waiting.isEmpty()) {
            String lane = waiting.keySet().stream().min(Comparator
                    .<String>comparingInt(name -> inUse.getOrDefault(name, 0))
                    .thenComparing(name -> waiting.get(name).peek().dueAt())).orElseThrow();
            Partition next = waiting.get(lane).peek();
            if (next.vcpu() > free) {
                if (next.queuedAt().plus(patience).isBefore(now)) {
                    return picked; // Keep what is free for it. Otherwise smaller jobs would overtake it for ever.
                }
                waiting.remove(lane);
                continue;
            }
            picked.add(waiting.get(lane).poll());
            free -= next.vcpu();
            inUse.merge(lane, next.vcpu(), Integer::sum);
            if (waiting.get(lane).isEmpty()) {
                waiting.remove(lane);
            }
        }
        int backfilling = inUse.getOrDefault(Dispatcher.BACKFILL, 0);
        while (backfills != null && !backfills.isEmpty()) {
            int vcpu = backfills.peek().vcpu();
            if (vcpu > free || backfilling > 0 && backfilling + vcpu > limit / 2) {
                break;
            }
            picked.add(backfills.poll());
            free -= vcpu;
            backfilling += vcpu;
        }
        return picked;
    }

    private static boolean isReady(Partition next, int limit, Instant now) {
        return next.vcpu() <= limit && (next.notBefore() == null || !next.notBefore().isAfter(now));
    }
}
