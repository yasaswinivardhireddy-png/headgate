package io.github.yasaswinivardhireddy.headgate.service.work;

import com.fasterxml.jackson.databind.json.JsonMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.github.yasaswinivardhireddy.headgate.model.Partition;
import io.github.yasaswinivardhireddy.headgate.model.State;
import io.github.yasaswinivardhireddy.headgate.monitor.Health;
import java.time.Clock;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.Map;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Writes metrics as log lines in CloudWatch's embedded metric format, so there is nothing to call and nothing to run. */
public final class Metrics {

    private static final Logger LOG = LoggerFactory.getLogger(Metrics.class);
    private static final Logger OUT = LoggerFactory.getLogger("metrics");
    private static final JsonMapper JSON = new JsonMapper();

    private final Clock clock;

    public Metrics(Clock clock) {
        this.clock = clock;
    }

    /** Sees every change that the controller makes. */
    public void changed(Partition before, Partition after) {
        if (before.state() == after.state()) {
            return;
        }
        LOG.info("{}: {} -> {}{}", after.id(), before.state(), after.state(),
                after.problems().isEmpty() ? "" : " " + after.problems());
        if (after.state() == State.AVAILABLE) {
            Map<String, Double> values = new LinkedHashMap<>();
            values.put("Published", 1.0);
            values.put("BuildSeconds", (double) after.buildSeconds());
            if (after.version() == 1) {
                values.put("MinutesAfterDue", Duration.between(after.dueAt(), after.firstAt()).toSeconds() / 60.0);
            }
            write(Map.of("Dataset", after.id().dataset()), values);
        } else if (after.state() == State.BLOCKED || after.state() == State.FAILED) {
            write(Map.of("Dataset", after.id().dataset()), Map.of(after.state() == State.BLOCKED ? "Blocked" : "Failed", 1.0));
        }
    }

    public void health(Health health) {
        writeWithTotal(Map.of("Dataset", health.dataset()), Map.of("Availability", health.availability(), "Quality", health.quality(),
                "Usability", health.usability(), "LatePeriods", (double) health.late().size()));
        if (!health.late().isEmpty()) {
            Health.Late first = health.late().get(0);
            LOG.warn("{} is late with {} periods, first {}: {}", health.dataset(), health.late().size(), first.period(), first.cause());
        }
    }

    public void capacity(Map<String, Integer> inUse) {
        inUse.forEach((lane, vcpu) -> write(Map.of("Lane", lane), Map.of("VcpuInUse", (double) vcpu)));
    }

    private void write(Map<String, String> dimensions, Map<String, Double> values) {
        write(dimensions, values, false);
    }

    /** Also without dimensions. An alarm needs that, because it cannot search for datasets. */
    private void writeWithTotal(Map<String, String> dimensions, Map<String, Double> values) {
        write(dimensions, values, true);
    }

    private void write(Map<String, String> dimensions, Map<String, Double> values, boolean withTotal) {
        ObjectNode line = JSON.createObjectNode();
        ObjectNode aws = line.putObject("_aws").put("Timestamp", clock.millis());
        ObjectNode directive = aws.putArray("CloudWatchMetrics").addObject().put("Namespace", "Headgate");
        ArrayNode sets = directive.putArray("Dimensions");
        ArrayNode names = sets.addArray();
        if (withTotal) {
            sets.addArray();
        }
        dimensions.forEach((name, value) -> {
            names.add(name);
            line.put(name, value);
        });
        ArrayNode metrics = directive.putArray("Metrics");
        values.forEach((name, value) -> {
            metrics.addObject().put("Name", name);
            line.put(name, value);
        });
        OUT.info(line.toString());
    }
}
