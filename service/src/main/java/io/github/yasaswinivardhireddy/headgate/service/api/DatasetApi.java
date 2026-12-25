package io.github.yasaswinivardhireddy.headgate.service.api;

import io.github.yasaswinivardhireddy.headgate.control.Intake;
import io.github.yasaswinivardhireddy.headgate.model.Check;
import io.github.yasaswinivardhireddy.headgate.model.Dataset;
import io.github.yasaswinivardhireddy.headgate.model.Dataset.Build;
import io.github.yasaswinivardhireddy.headgate.model.Grain;
import io.github.yasaswinivardhireddy.headgate.model.Partition;
import io.github.yasaswinivardhireddy.headgate.model.PartitionId;
import io.github.yasaswinivardhireddy.headgate.model.Period;
import io.github.yasaswinivardhireddy.headgate.monitor.Health;
import io.github.yasaswinivardhireddy.headgate.monitor.Inspector;
import io.github.yasaswinivardhireddy.headgate.port.Hints;
import io.github.yasaswinivardhireddy.headgate.port.Store;
import io.github.yasaswinivardhireddy.headgate.service.Settings;
import io.github.yasaswinivardhireddy.headgate.service.aws.DynamoCatalog;
import java.time.Clock;
import java.time.Instant;
import java.time.LocalDate;
import java.util.Collection;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.springframework.context.annotation.Profile;
import org.springframework.http.HttpStatus;
import org.springframework.http.ProblemDetail;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;

/** What teams use: they define datasets, announce data, and see where it is. Everybody may read, only owners may change. */
@RestController
@Profile("api")
@RequestMapping("/v1")
class DatasetApi {

    /** API Gateway puts the caller here after it has checked the signature, and drops whatever a client sent. */
    private static final String CALLER = "x-caller-arn";
    private static final Pattern ROLE = Pattern.compile("arn:aws:(?:sts|iam)::\\d+:(?:assumed-role|role)/([^/]+)(?:/.*)?");
    private static final int MOST_PERIODS = 1000;

    record Definition(String owner, Grain grain, String timeColumn, int readyWithinMinutes, LocalDate startFrom,
                      List<Check> checks, Build build) {
    }

    record Range(String from, String to) {
    }

    record View(String partition, String state, long version, String snapshot, Instant firstAt, Instant publishedAt, Instant dueAt,
                long rows, long bytes, int files, int attempt, Map<String, String> builtFrom, List<String> problems) {

        static View of(Partition p) {
            return new View(p.id().toString(), p.state().name(), p.version(), p.snapshot(), p.firstAt(), p.publishedAt(), p.dueAt(),
                    p.rows(), p.bytes(), p.files(), p.attempt(), p.builtFrom(), p.problems());
        }
    }

    private final DynamoCatalog catalog;
    private final Store store;
    private final Hints hints;
    private final Intake intake;
    private final Inspector inspector;
    private final Settings settings;
    private final Clock clock;

    DatasetApi(DynamoCatalog catalog, Store store, Hints hints, Intake intake, Inspector inspector, Settings settings, Clock clock) {
        this.catalog = catalog;
        this.store = store;
        this.hints = hints;
        this.intake = intake;
        this.inspector = inspector;
        this.settings = settings;
        this.clock = clock;
    }

    @GetMapping("/datasets")
    Collection<Dataset> list() {
        return catalog.get().all();
    }

    @GetMapping("/datasets/{id}")
    Dataset find(@PathVariable String id) {
        return catalog.get().find(id).orElseThrow(() -> new ResponseStatusException(HttpStatus.NOT_FOUND, "There is no " + id + "."));
    }

    /** Then builds every period since the start date for which there is data, so this is also how a backfill begins. */
    @PutMapping("/datasets/{id}")
    Dataset define(@PathVariable String id, @RequestBody Definition body, @RequestHeader(CALLER) String caller) {
        catalog.get().find(id).ifPresent(existing -> requireOwner(existing.owner(), caller));
        requireOwner(body.owner(), caller);
        if (body.build() != null && body.build().vcpu() > settings.maxVcpu()) {
            throw new IllegalArgumentException("All jobs together may use " + settings.maxVcpu() + " vCPU.");
        }
        Dataset dataset = new Dataset(id, body.owner(), body.grain(), body.timeColumn(), body.readyWithinMinutes(), body.startFrom(),
                body.checks(), body.build());
        catalog.save(dataset);
        if (dataset.isBuiltHere()) {
            hints.send(dataset.firstPeriod().to(Period.lastComplete(dataset.grain(), clock.instant()))
                    .map(period -> new PartitionId(id, period)).toList());
        }
        return dataset;
    }

    @GetMapping("/datasets/{id}/health")
    Health health(@PathVariable String id) {
        return inspector.inspect(find(id));
    }

    @GetMapping("/datasets/{id}/periods/{period}")
    View period(@PathVariable String id, @PathVariable String period) {
        PartitionId partition = new PartitionId(find(id).id(), Period.parse(period));
        return View.of(store.find(partition).orElseGet(() -> Partition.unknown(partition)));
    }

    /** A producer says that a period is complete, or that it has changed. */
    @PostMapping("/datasets/{id}/periods/{period}")
    @ResponseStatus(HttpStatus.ACCEPTED)
    View arrived(@PathVariable String id, @PathVariable String period, @RequestHeader(CALLER) String caller) {
        Dataset dataset = owned(id, caller);
        if (dataset.isBuiltHere()) {
            throw new IllegalArgumentException(id + " is built here. Ask for a rebuild instead.");
        }
        return View.of(intake.arrived(dataset, partition(dataset, period)));
    }

    /** Publishes a period although its checks failed. */
    @PostMapping("/datasets/{id}/periods/{period}/acceptance")
    @ResponseStatus(HttpStatus.ACCEPTED)
    View accept(@PathVariable String id, @PathVariable String period, @RequestHeader(CALLER) String caller) {
        return View.of(intake.accept(partition(owned(id, caller), period)));
    }

    @PostMapping("/datasets/{id}/rebuilds")
    @ResponseStatus(HttpStatus.ACCEPTED)
    Map<String, Integer> rebuild(@PathVariable String id, @RequestBody Range range, @RequestHeader(CALLER) String caller) {
        Dataset dataset = owned(id, caller);
        if (!dataset.isBuiltHere()) {
            throw new IllegalArgumentException(id + " is not built here.");
        }
        Period to = partition(dataset, range.to()).period();
        List<Period> periods = partition(dataset, range.from()).period().to(to).limit(MOST_PERIODS + 1L).toList();
        if (periods.size() > MOST_PERIODS) {
            throw new IllegalArgumentException("Ask for at most " + MOST_PERIODS + " periods at a time.");
        }
        periods.forEach(period -> intake.rebuild(new PartitionId(id, period)));
        return Map.of("periods", periods.size());
    }

    @GetMapping("/capacity")
    Map<String, Object> capacity() {
        return Map.of("maxVcpu", settings.maxVcpu(), "inUse", store.capacityInUse());
    }

    private Dataset owned(String id, String caller) {
        Dataset dataset = find(id);
        requireOwner(dataset.owner(), caller);
        return dataset;
    }

    /** Every team has a role with its name. */
    private static void requireOwner(String owner, String caller) {
        Matcher role = ROLE.matcher(caller);
        if (!role.matches() || !role.group(1).equals(owner)) {
            throw new ResponseStatusException(HttpStatus.FORBIDDEN, "Only the role " + owner + " may do this.");
        }
    }

    private PartitionId partition(Dataset dataset, String text) {
        Period period = Period.parse(text);
        if (period.grain() != dataset.grain() || period.compareTo(dataset.firstPeriod()) < 0
                || period.completeAt().isAfter(clock.instant())) {
            throw new IllegalArgumentException("%s has one period per %s, from %s until now.".formatted(dataset.id(),
                    dataset.grain().name().toLowerCase(Locale.ROOT), dataset.firstPeriod()));
        }
        return new PartitionId(dataset.id(), period);
    }

    @ExceptionHandler(IllegalArgumentException.class)
    ProblemDetail invalid(IllegalArgumentException e) {
        return ProblemDetail.forStatusAndDetail(HttpStatus.BAD_REQUEST, e.getMessage());
    }

    @ExceptionHandler(IllegalStateException.class)
    ProblemDetail conflict(IllegalStateException e) {
        return ProblemDetail.forStatusAndDetail(HttpStatus.CONFLICT, e.getMessage());
    }
}
