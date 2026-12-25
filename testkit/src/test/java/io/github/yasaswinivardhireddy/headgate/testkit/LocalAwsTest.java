package io.github.yasaswinivardhireddy.headgate.testkit;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.yasaswinivardhireddy.headgate.model.Dataset;
import io.github.yasaswinivardhireddy.headgate.model.PartitionId;
import io.github.yasaswinivardhireddy.headgate.testkit.aws.AwsApi.Faults;
import io.github.yasaswinivardhireddy.headgate.testkit.aws.LocalAws;
import io.github.yasaswinivardhireddy.headgate.testkit.aws.PretendEngine;
import java.nio.file.Path;
import java.time.Duration;
import java.time.LocalDate;
import org.junit.jupiter.api.Test;

/** The stand-in for AWS is good enough for Iceberg: tables in Glue, metadata in S3. */
class LocalAwsTest {

    @Test
    void keepsIcebergTables() throws Exception {
        try (LocalAws aws = new LocalAws(Path.of("target/native").toAbsolutePath(), "localhost",
                catalog -> new PretendEngine(catalog, Duration.ZERO), Faults.NONE)) {
            PretendEngine engine = (PretendEngine) aws.engine();
            Dataset clicks = Ads.datasets(LocalDate.of(2026, 12, 20)).get(1);
            engine.createTable(clicks);
            PartitionId five = PartitionId.parse("ads.clicks/2026-12-20T05");

            engine.write(five, 41, false);
            engine.write(five, 42, false);
            engine.write(PartitionId.parse("ads.clicks/2026-12-20T06"), 7, false);

            assertThat(engine.visible(five)).contains(42L);
            assertThat(engine.visible(PartitionId.parse("ads.clicks/2026-12-20T07"))).isEmpty();
        }
    }
}
