package io.github.yasaswinivardhireddy.headgate.testkit.aws;

import io.github.yasaswinivardhireddy.headgate.model.Dataset;
import io.github.yasaswinivardhireddy.headgate.model.Grain;
import io.github.yasaswinivardhireddy.headgate.model.PartitionId;
import io.github.yasaswinivardhireddy.headgate.model.Period;
import io.github.yasaswinivardhireddy.headgate.testkit.Oracle;
import java.io.IOException;
import java.time.Duration;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.SortedMap;
import java.util.TreeMap;
import java.util.UUID;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.ReplacePartitions;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.TableScan;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.expressions.Expression;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.types.Types;

/**
 * Jobs and queries without Spark: they make real Iceberg commits with files that do not exist. The name of a file says what
 * it would contain, see {@link Oracle}.
 */
public final class PretendEngine implements Engine {

    private static final Pattern FILE = Pattern.compile(".*/content(-?\\d+)(bad)?\\.parquet");
    private static final Pattern SQL = Pattern.compile("SELECT .* FROM \"(\\w+)\"\\.\"(\\w+)\" FOR VERSION AS OF (\\d+) WHERE "
            + "at (?:= DATE|>= TIMESTAMP) '([^']+)'.*");
    private static final String TIME = "at";

    private final Catalog catalog;
    private final Duration jobTime;

    /** @param catalog of Iceberg tables */
    public PretendEngine(Catalog catalog, Duration jobTime) {
        this.catalog = catalog;
        this.jobTime = jobTime;
    }

    public void createTable(Dataset dataset) {
        Types.NestedField time = Types.NestedField.required(1, TIME,
                dataset.grain() == Grain.DAY ? Types.DateType.get() : Types.TimestampType.withoutZone());
        Schema schema = new Schema(time, Types.NestedField.required(2, "id", Types.StringType.get()));
        PartitionSpec.Builder spec = PartitionSpec.builderFor(schema);
        catalog.createTable(TableIdentifier.parse(dataset.id()), schema,
                dataset.grain() == Grain.DAY ? spec.identity(TIME).build() : spec.hour(TIME).build(),
                Map.of(TableProperties.WRITE_AUDIT_PUBLISH_ENABLED, "true", TableProperties.COMMIT_NUM_RETRIES, "30",
                        TableProperties.COMMIT_MIN_RETRY_WAIT_MS, "20", TableProperties.COMMIT_MAX_RETRY_WAIT_MS, "500"));
    }

    /** What a producer from outside does. */
    public void write(PartitionId id, long content, boolean isBad) {
        overwrite(id, content, isBad).commit();
    }

    @Override
    public void run(Job job) throws Exception {
        PartitionId output = Oracle.output(job.arguments());
        SortedMap<String, Long> inputs = new TreeMap<>();
        for (Map.Entry<String, String> input : Oracle.inputs(job.arguments()).entrySet()) {
            Matcher file = file(PartitionId.parse(input.getKey()), Long.valueOf(input.getValue())).orElseThrow();
            if (file.group(2) != null) {
                throw new AssertionError(output + " was built from bad data");
            }
            inputs.put(input.getKey(), Long.valueOf(file.group(1)));
        }
        Thread.sleep(jobTime);
        overwrite(output, Oracle.contentOf(output, inputs), false).set("wap.id", Oracle.value(job.arguments(), "--token")).stageOnly()
                .commit();
    }

    /** Only knows the queries that check a period. */
    @Override
    public List<String> query(String sql) throws IOException {
        Matcher parts = SQL.matcher(sql);
        if (!parts.matches()) {
            throw new IllegalArgumentException("Not a check: " + sql);
        }
        String time = parts.group(4).replace(' ', 'T');
        Period period = Period.parse(time.substring(0, time.length() > 10 ? 13 : 10));
        PartitionId id = new PartitionId(parts.group(1) + "." + parts.group(2), period);
        Matcher file = file(id, Long.valueOf(parts.group(3))).orElseThrow();
        return List.of("1000", file.group(2) == null ? "0" : "5");
    }

    /** What readers of a table find in a partition now. */
    public Optional<Long> visible(PartitionId id) {
        try {
            return file(id, null).map(file -> Long.valueOf(file.group(1)));
        } catch (IOException e) {
            throw new IllegalStateException(e);
        }
    }

    private Optional<Matcher> file(PartitionId id, Long snapshot) throws IOException {
        Table table = catalog.loadTable(TableIdentifier.parse(id.dataset()));
        TableScan scan = table.newScan().filter(filter(id.period()));
        try (CloseableIterable<FileScanTask> tasks = (snapshot == null ? scan : scan.useSnapshot(snapshot)).planFiles()) {
            Optional<Matcher> found = Optional.empty();
            for (FileScanTask task : tasks) {
                if (found.isPresent()) {
                    throw new AssertionError(id + " has two files, but every write replaces the partition");
                }
                Matcher file = FILE.matcher(task.file().location());
                if (!file.matches()) {
                    throw new AssertionError("Unknown file " + task.file().location());
                }
                found = Optional.of(file);
            }
            return found;
        }
    }

    private static Expression filter(Period period) {
        return period.grain() == Grain.DAY ? Expressions.equal(TIME, period.toString())
                : Expressions.and(Expressions.greaterThanOrEqual(TIME, period.start().toString()),
                        Expressions.lessThan(TIME, period.end().toString()));
    }

    private ReplacePartitions overwrite(PartitionId id, long content, boolean isBad) {
        Table table = catalog.loadTable(TableIdentifier.parse(id.dataset()));
        GenericRecord partition = GenericRecord.create(table.spec().partitionType());
        ChronoUnit unit = id.period().grain().unit();
        long number = unit.between(LocalDateTime.ofEpochSecond(0, 0, ZoneOffset.UTC), id.period().start());
        partition.set(0, (int) number);
        DataFile file = DataFiles.builder(table.spec()).withPartition(partition).withFormat("parquet").withRecordCount(1000)
                .withPath("%s/data/%s/content%d%s.parquet".formatted(table.location(), UUID.randomUUID(), content, isBad ? "bad" : ""))
                .withFileSizeInBytes(128L << 20).build();
        return table.newReplacePartitions().addFile(file);
    }
}
