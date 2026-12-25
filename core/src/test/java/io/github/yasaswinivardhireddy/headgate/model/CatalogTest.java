package io.github.yasaswinivardhireddy.headgate.model;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.yasaswinivardhireddy.headgate.model.Dataset.Build;
import io.github.yasaswinivardhireddy.headgate.model.Dataset.Input;
import java.time.LocalDate;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;
import org.junit.jupiter.api.Test;

class CatalogTest {

    private static final LocalDate FIRST = LocalDate.of(2026, 12, 20);

    private static Dataset source(String id, Grain grain) {
        return source(id, grain, FIRST);
    }

    private static Dataset source(String id, Grain grain, LocalDate first) {
        return new Dataset(id, "ingest", grain, "at", 30, first, List.of(), null);
    }

    private static Dataset built(String id, Grain grain, Input... inputs) {
        return new Dataset(id, "ads", grain, "at", 30, FIRST, List.of(), new Build(List.of(inputs), "s3://b/a.jar", "Job", 8, 3, 60));
    }

    /** If a partition needs another, that one has to know about it. Otherwise nobody would tell it that its input is there. */
    @Test
    void agreesWithItselfInBothDirections() {
        for (Grain from : Grain.values()) {
            for (Grain to : Grain.values()) {
                for (int before = -1; before <= 3; before++) {
                    for (int after = -before; after <= 3; after++) {
                        Catalog catalog = new Catalog(List.of(source("a.a", from, FIRST.minusDays(9)),
                                built("b.b", to, new Input("a.a", before, after))));
                        List<PartitionId> outputs = Period.parse(to == Grain.DAY ? "2026-12-20" : "2026-12-20T00")
                                .to(Period.parse(to == Grain.DAY ? "2026-12-30" : "2026-12-30T00"))
                                .map(p -> new PartitionId("b.b", p)).toList();
                        Period.parse(from == Grain.DAY ? "2026-12-23" : "2026-12-23T00")
                                .to(Period.parse(from == Grain.DAY ? "2026-12-26" : "2026-12-26T00"))
                                .map(p -> new PartitionId("a.a", p)).forEach(input -> {
                                    Set<PartitionId> users = outputs.stream().filter(output -> catalog.inputs(output).contains(input))
                                            .collect(Collectors.toSet());
                                    assertThat(Set.copyOf(catalog.dependents(input))).isEqualTo(users);
                                });
                    }
                }
            }
        }
    }

    @Test
    void countsAnInputThatIsUsedTwiceOnce() {
        Catalog catalog = new Catalog(List.of(source("a.a", Grain.DAY),
                built("b.b", Grain.DAY, new Input("a.a", 0, 0), new Input("a.a", 1, 0))));

        assertThat(catalog.inputs(PartitionId.parse("b.b/2026-12-24"))).hasToString("[a.a/2026-12-24, a.a/2026-12-23]");
        assertThat(catalog.dependents(PartitionId.parse("a.a/2026-12-24"))).hasToString("[b.b/2026-12-24, b.b/2026-12-25]");
    }

    @Test
    void doesNotWaitForInputFromBeforeTheInputBegan() {
        Catalog catalog = new Catalog(List.of(source("a.a", Grain.HOUR), built("b.b", Grain.HOUR, new Input("a.a", 1, 0))));

        assertThat(catalog.inputs(PartitionId.parse("b.b/2026-12-20T00"))).hasToString("[a.a/2026-12-20T00]");
        assertThat(catalog.inputs(PartitionId.parse("b.b/2026-12-20T01"))).hasToString("[a.a/2026-12-20T00, a.a/2026-12-20T01]");
    }

    @Test
    void refusesWhatCannotWork() {
        Dataset clicks = source("ads.clicks", Grain.HOUR);
        refuses("a.a is built from itself", built("a.a", Grain.DAY, new Input("b.b", 0, 0)),
                built("b.b", Grain.DAY, new Input("a.a", 0, 0)));
        refuses("b.b needs a.a, which does not exist", built("b.b", Grain.DAY, new Input("a.a", 0, 0)));
        refuses("b.b has a period for which there is none of ads.clicks", clicks,
                built("b.b", Grain.HOUR, new Input("ads.clicks", 0, -1)));
        refuses("b.b has a period for which there is none of ads.clicks", clicks,
                built("b.b", Grain.HOUR, new Input("ads.clicks", 1, -1)));
        refuses("clicks is not a table name", source("clicks", Grain.DAY));
        refuses("ads.clicks has an invalid check", with(clicks, new Check(Check.Kind.ALWAYS, "id > 0; DROP TABLE x")));
        refuses("ads.clicks has an invalid check", with(clicks, new Check(Check.Kind.NOT_NULL, "id) OR (1=1")));
        refuses("ads.clicks has an invalid check", with(clicks, new Check(Check.Kind.STEADY_ROWS, "lots")));
        refuses("b.b needs at least 8 vCPU", clicks, new Dataset("b.b", "ads", Grain.DAY, "at", 30, FIRST, List.of(),
                new Build(List.of(new Input("ads.clicks", 0, 0)), "s3://b/a.jar", "Job", 4, 3, 60)));
        refuses("b.b has no valid main class", clicks, new Dataset("b.b", "ads", Grain.DAY, "at", 30, FIRST, List.of(),
                new Build(List.of(new Input("ads.clicks", 0, 0)), "s3://b/a.jar", "Job --conf spark.jars=http://evil", 8, 3, 60)));
    }

    private static Dataset with(Dataset dataset, Check check) {
        return new Dataset(dataset.id(), dataset.owner(), dataset.grain(), dataset.timeColumn(), dataset.readyWithinMinutes(),
                dataset.startFrom(), List.of(check), null);
    }

    private static void refuses(String reason, Dataset... datasets) {
        assertThatThrownBy(() -> new Catalog(List.of(datasets))).isInstanceOf(IllegalArgumentException.class).hasMessageStartingWith(reason);
    }
}
