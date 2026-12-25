package io.github.yasaswinivardhireddy.headgate.service;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.yasaswinivardhireddy.headgate.model.Dataset;
import io.github.yasaswinivardhireddy.headgate.model.Grain;
import io.github.yasaswinivardhireddy.headgate.port.Store;
import io.github.yasaswinivardhireddy.headgate.service.aws.DynamoCatalog;
import io.github.yasaswinivardhireddy.headgate.service.aws.DynamoStore;
import io.github.yasaswinivardhireddy.headgate.testkit.Ads;
import io.github.yasaswinivardhireddy.headgate.testkit.StoreContract;
import io.github.yasaswinivardhireddy.headgate.testkit.aws.LocalAws;
import java.time.Clock;
import java.time.LocalDate;
import java.util.List;
import java.util.stream.IntStream;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

/** The store on DynamoDB keeps the same promises as the one in the simulator. */
class DynamoStoreTest extends StoreContract {

    /** Not the one of the service, whose leader would look after what these tests leave overdue. */
    private static final String TABLE = "store-test";

    private final LocalAws aws = SharedAws.get();
    private final Store store = new DynamoStore(aws.dynamo(), TABLE, Clock.systemUTC());

    @BeforeAll
    static void createTable() {
        SharedAws.get().createTable(TABLE);
    }

    @Override
    protected Store store() {
        return store;
    }

    @Test
    void seesChangesOfTheCatalogAtOnce() {
        DynamoCatalog writer = new DynamoCatalog(aws.dynamo(), TABLE);
        DynamoCatalog reader = new DynamoCatalog(aws.dynamo(), TABLE);
        LocalDate day = LocalDate.of(2026, 12, 20);
        reader.get();

        List<Dataset> datasets = Ads.datasets(day);
        datasets.forEach(writer::save);

        assertThat(reader.get().all()).containsAll(datasets);
        assertThat(reader.get()).isSameAs(reader.get());
        assertThatThrownBy(() -> writer.save(Ads.built("ads.broken", "billing", Grain.DAY, 8, day, new Dataset.Input("ads.nothing", 0, 0))))
                .isInstanceOf(IllegalArgumentException.class).hasMessage("ads.broken needs ads.nothing, which does not exist.");
    }

    @Test
    void keepsChangesThatHappenAtTheSameTime() {
        LocalDate day = LocalDate.of(2026, 12, 20);
        IntStream.range(0, 12).parallel().forEach(i ->
                new DynamoCatalog(aws.dynamo(), TABLE).save(Ads.source("same.time" + i, Grain.DAY, day)));

        assertThat(new DynamoCatalog(aws.dynamo(), TABLE).get().all()).extracting(Dataset::id)
                .containsAll(IntStream.range(0, 12).mapToObj(i -> "same.time" + i).toList());
    }
}
