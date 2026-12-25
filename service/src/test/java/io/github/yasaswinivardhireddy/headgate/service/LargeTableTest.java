package io.github.yasaswinivardhireddy.headgate.service;

import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.yasaswinivardhireddy.headgate.model.Dataset;
import io.github.yasaswinivardhireddy.headgate.model.Grain;
import io.github.yasaswinivardhireddy.headgate.model.Period;
import io.github.yasaswinivardhireddy.headgate.port.Lake.Published;
import io.github.yasaswinivardhireddy.headgate.service.aws.IcebergLake;
import io.github.yasaswinivardhireddy.headgate.testkit.Ads;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.SplittableRandom;
import java.util.UUID;
import java.util.function.LongSupplier;
import java.util.stream.IntStream;
import org.apache.iceberg.AppendFiles;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.Metrics;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.ReplacePartitions;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.types.Conversions;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.types.Types.NestedField;
import org.junit.jupiter.api.Test;

/**
 * Publishing an hour stays quick however large the table is, because only the metadata around that hour is read. The table has
 * the metadata of real files, with statistics for every column, but not the files themselves. Run this with
 * {@code -Dterabytes=1000 -DargLine=-Xmx8g} for a petabyte.
 */
class LargeTableTest {

    private static final long FILE = 512L << 20; // What Iceberg aims for.
    private static final long ROWS = 4_000_000;
    private static final int COLUMNS = 12;
    private static final int HOURS = 2 * 365 * 24;
    private static final int TIMES = 10;
    private static final Period LAST = Period.parse("2026-11-30T23");
    private static final SplittableRandom RANDOM = new SplittableRandom(1);

    @Test
    void publishesAnHourQuicklyHoweverLargeTheTable() throws Exception {
        long terabytes = Long.getLong("terabytes", 20);
        Map<String, Object> small = measure("large.small", 1);
        Map<String, Object> large = measure("large.large", terabytes);

        String json = new ObjectMapper().writerWithDefaultPrettyPrinter().writeValueAsString(List.of(small, large));
        System.out.println(json);
        Files.writeString(Path.of("target/large-table.json"), json + "\n");
    }

    private static Map<String, Object> measure(String name, long terabytes) {
        Dataset dataset = Ads.source(name, Grain.HOUR, LocalDate.of(2024, 12, 1));
        List<NestedField> columns = new ArrayList<>();
        columns.add(NestedField.required(1, dataset.timeColumn(), Types.TimestampType.withoutZone()));
        IntStream.rangeClosed(2, COLUMNS).forEach(id -> columns.add(NestedField.optional(id, "column" + id, Types.LongType.get())));
        Schema schema = new Schema(columns);
        Catalog catalog = SharedAws.get().catalog();
        Table table = catalog.createTable(TableIdentifier.parse(name), schema,
                PartitionSpec.builderFor(schema).hour(dataset.timeColumn()).build(),
                Map.of(TableProperties.WRITE_AUDIT_PUBLISH_ENABLED, "true"));
        int filesPerHour = (int) Math.max(1, terabytes * 1_000_000_000_000L / FILE / HOURS);
        int hours = (int) Math.min(HOURS, terabytes * 1_000_000_000_000L / FILE);
        for (int from = 0; from < hours; from += 24 * 30) { // A commit for every month.
            AppendFiles month = table.newFastAppend();
            for (int hour = from; hour < Math.min(hours, from + 24 * 30); hour++) {
                for (int i = 0; i < filesPerHour; i++) {
                    month.appendFile(file(table, LAST.plus(-hour)));
                }
            }
            month.commit();
        }

        IcebergLake lake = new IcebergLake(catalog);
        List<Long> publish = new ArrayList<>();
        for (int n = 0; n < TIMES; n++) {
            Period period = LAST.plus(-n * 7L);
            String token = "hg-large-" + name + "-" + n;
            ReplacePartitions staged = table.newReplacePartitions();
            IntStream.range(0, filesPerHour + 1).forEach(i -> staged.addFile(file(table, period)));
            staged.set("wap.id", token).stageOnly().commit();

            Published[] published = new Published[1];
            publish.add(millis(() -> {
                published[0] = lake.publish(dataset, period, token);
                return 0;
            }));
            assertThat(published[0].files()).isEqualTo(filesPerHour + 1);
            assertThat(published[0].rows()).isEqualTo(ROWS * (filesPerHour + 1));
            assertThat(lake.publish(dataset, period, token)).as("again").isEqualTo(published[0]);
        }
        long first = publish.remove(0); // Iceberg uses it to merge metadata that all those commits left behind.
        publish.sort(null);
        Map<String, Object> result = new LinkedHashMap<>();
        result.put("terabytes", terabytes);
        result.put("files", (long) hours * filesPerHour);
        result.put("publish_first_ms", first);
        result.put("publish_median_ms", publish.get(publish.size() / 2));
        result.put("publish_max_ms", publish.get(publish.size() - 1));
        return result;
    }

    private static long millis(LongSupplier work) {
        long start = System.nanoTime();
        work.getAsLong();
        return (System.nanoTime() - start) / 1_000_000;
    }

    private static DataFile file(Table table, Period period) {
        GenericRecord partition = GenericRecord.create(table.spec().partitionType());
        partition.set(0, (int) ChronoUnit.HOURS.between(LocalDateTime.ofEpochSecond(0, 0, ZoneOffset.UTC), period.start()));
        String name = "00000-0-" + new UUID(RANDOM.nextLong(), RANDOM.nextLong()) + "-00001.parquet";
        return DataFiles.builder(table.spec()).withPartition(partition).withFormat("parquet").withMetrics(metrics())
                .withPath(table.location() + "/data/at_hour=" + period + "/" + name).withFileSizeInBytes(FILE).build();
    }

    private static Metrics metrics() {
        Map<Integer, Long> sizes = new HashMap<>();
        Map<Integer, Long> values = new HashMap<>();
        Map<Integer, Long> nulls = new HashMap<>();
        Map<Integer, ByteBuffer> lowest = new HashMap<>();
        Map<Integer, ByteBuffer> highest = new HashMap<>();
        for (int column = 1; column <= COLUMNS; column++) {
            sizes.put(column, 10_000_000L + RANDOM.nextInt(50_000_000));
            values.put(column, ROWS);
            nulls.put(column, (long) RANDOM.nextInt(1000));
            if (column > 1) {
                lowest.put(column, Conversions.toByteBuffer(Types.LongType.get(), RANDOM.nextLong() >>> 8));
                highest.put(column, Conversions.toByteBuffer(Types.LongType.get(), RANDOM.nextLong() >>> 8));
            }
        }
        return new Metrics(ROWS, sizes, values, nulls, null, lowest, highest);
    }
}