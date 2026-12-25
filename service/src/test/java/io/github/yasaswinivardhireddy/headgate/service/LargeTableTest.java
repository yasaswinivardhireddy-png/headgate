package io.github.yasaswinivardhireddy.headgate.service;

import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.yasaswinivardhireddy.headgate.model.Dataset;
import io.github.yasaswinivardhireddy.headgate.model.Grain;
import io.github.yasaswinivardhireddy.headgate.model.Period;
import io.github.yasaswinivardhireddy.headgate.port.Lake.Published;
import io.github.yasaswinivardhireddy.headgate.service.aws.IcebergLake;
import io.github.yasaswinivardhireddy.headgate.testkit.Ads;
import io.github.yasaswinivardhireddy.headgate.testkit.aws.PretendEngine;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.LongSupplier;
import java.util.stream.IntStream;
import org.apache.iceberg.AppendFiles;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.ReplacePartitions;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.GenericRecord;
import org.junit.jupiter.api.Test;

/**
 * Publishing an hour takes about as long in a huge table as in a small one, because only the metadata of that hour is read.
 * The table has the metadata of real files, but not the files. Run it with {@code -Dterabytes=1000} for a petabyte.
 */
class LargeTableTest {

    private static final long FILE = 256L << 20;
    private static final long ROWS = 2_000_000;
    private static final int HOURS = 2 * 365 * 24;
    private static final int TIMES = 9;
    private static final Period LAST = Period.parse("2026-11-30T23");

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
        PretendEngine engine = (PretendEngine) SharedAws.get().engine();
        engine.createTable(dataset);
        Table table = SharedAws.get().catalog().loadTable(TableIdentifier.parse(name));
        int filesPerHour = (int) Math.max(1, terabytes * 1_000_000_000_000L / FILE / HOURS);
        int hours = (int) Math.min(HOURS, terabytes * 1_000_000_000_000L / FILE);
        for (int from = 0; from < hours; from += 24 * 30) { // A commit for every month.
            AppendFiles month = table.newFastAppend();
            for (int hour = from; hour < Math.min(hours, from + 24 * 30); hour++) {
                for (int i = 0; i < filesPerHour; i++) {
                    month.appendFile(file(table, LAST.plus(-hour), "first-" + i));
                }
            }
            month.commit();
        }

        IcebergLake lake = new IcebergLake(SharedAws.get().catalog());
        List<Long> publish = new ArrayList<>();
        for (int n = 0; n < TIMES; n++) {
            Period period = LAST.plus(-n * 7L);
            String token = "hg-large-" + name + "-" + n;
            ReplacePartitions staged = table.newReplacePartitions();
            IntStream.range(0, filesPerHour + 1).forEach(i -> staged.addFile(file(table, period, "second-" + i)));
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
        publish.sort(null);
        Map<String, Object> result = new LinkedHashMap<>();
        result.put("terabytes", terabytes);
        result.put("files", (long) hours * filesPerHour);
        result.put("publish_median_ms", publish.get(TIMES / 2));
        result.put("publish_max_ms", publish.get(TIMES - 1));
        return result;
    }

    private static long millis(LongSupplier work) {
        long start = System.nanoTime();
        work.getAsLong();
        return (System.nanoTime() - start) / 1_000_000;
    }

    private static DataFile file(Table table, Period period, String name) {
        GenericRecord partition = GenericRecord.create(table.spec().partitionType());
        partition.set(0, (int) ChronoUnit.HOURS.between(LocalDateTime.ofEpochSecond(0, 0, ZoneOffset.UTC), period.start()));
        return DataFiles.builder(table.spec()).withPartition(partition).withFormat("parquet").withRecordCount(ROWS)
                .withPath(table.location() + "/data/" + period + "/" + name + ".parquet").withFileSizeInBytes(FILE).build();
    }
}
