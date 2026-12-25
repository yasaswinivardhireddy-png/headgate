package io.github.yasaswinivardhireddy.headgate.testkit;

import io.github.yasaswinivardhireddy.headgate.model.Catalog;
import io.github.yasaswinivardhireddy.headgate.model.Dataset;
import io.github.yasaswinivardhireddy.headgate.model.PartitionId;
import io.github.yasaswinivardhireddy.headgate.model.Period;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.SortedMap;
import java.util.TreeMap;
import java.util.function.Function;

/**
 * Knows what a lake must contain in the end. In simulations a number stands for all rows of a partition. It is different for
 * any other version of any input, so comparing numbers shows whether everything was built from the right data.
 */
public final class Oracle {

    private Oracle() {
    }

    /** What a job writes, given the contents of its inputs. */
    public static long contentOf(PartitionId id, SortedMap<String, Long> inputs) {
        long content = id.toString().hashCode();
        for (Map.Entry<String, Long> input : inputs.entrySet()) {
            content = content * 1_000_003 + input.getKey().hashCode() * 31L + input.getValue();
        }
        return content;
    }

    /** What a build from scratch would give, or nothing when some input is missing. */
    public static Optional<Long> expected(Catalog catalog, PartitionId id, Function<PartitionId, Optional<Long>> source) {
        Dataset dataset = catalog.find(id.dataset()).orElseThrow();
        if (!dataset.isBuiltHere()) {
            return source.apply(id);
        }
        if (id.period().compareTo(dataset.firstPeriod()) < 0) {
            return Optional.empty();
        }
        SortedMap<String, Long> inputs = new TreeMap<>();
        for (PartitionId input : catalog.inputs(id)) {
            Optional<Long> content = expected(catalog, input, source);
            if (content.isEmpty()) {
                return Optional.empty();
            }
            inputs.put(input.toString(), content.get());
        }
        return Optional.of(contentOf(id, inputs));
    }

    /** The partition that a job writes. */
    public static PartitionId output(List<String> arguments) {
        return new PartitionId(value(arguments, "--output"), Period.parse(value(arguments, "--period")));
    }

    public static String value(List<String> arguments, String name) {
        return arguments.get(arguments.indexOf(name) + 1);
    }

    /** The partitions that a job reads, each with the snapshot to read it from. */
    public static SortedMap<String, String> inputs(List<String> arguments) {
        SortedMap<String, String> snapshots = new TreeMap<>();
        for (int i = 0; i < arguments.size(); i++) {
            if (arguments.get(i).equals("--input")) {
                String[] parts = arguments.get(i + 1).split("[@=]");
                for (String period : parts[2].split(",")) {
                    snapshots.put(parts[0] + "/" + period, parts[1]);
                }
            }
        }
        return snapshots;
    }
}
