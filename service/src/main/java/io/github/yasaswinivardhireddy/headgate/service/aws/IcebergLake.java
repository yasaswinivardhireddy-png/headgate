package io.github.yasaswinivardhireddy.headgate.service.aws;

import io.github.yasaswinivardhireddy.headgate.model.Dataset;
import io.github.yasaswinivardhireddy.headgate.model.Grain;
import io.github.yasaswinivardhireddy.headgate.model.Period;
import io.github.yasaswinivardhireddy.headgate.port.Lake;
import java.io.Closeable;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.time.ZoneOffset;
import java.util.Optional;
import java.util.stream.StreamSupport;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.exceptions.CherrypickAncestorCommitException;
import org.apache.iceberg.exceptions.DuplicateWAPCommitException;
import org.apache.iceberg.exceptions.NoSuchTableException;
import org.apache.iceberg.exceptions.ValidationException;
import org.apache.iceberg.expressions.Expression;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.util.SnapshotUtil;

/**
 * Publishes with Iceberg's write-audit-publish. A job writes a snapshot that carries the token of its build and that is not
 * part of the table yet. Publishing makes it so in a single commit, without copying any data.
 */
public final class IcebergLake implements Lake, AutoCloseable {

    private static final String STAGED = "wap.id";
    private static final String PUBLISHED = "published-wap-id";

    private final Catalog catalog;

    public IcebergLake(Catalog catalog) {
        this.catalog = catalog;
    }

    @Override
    public Optional<String> current(String dataset) {
        try {
            return Optional.ofNullable(load(dataset).currentSnapshot()).map(snapshot -> Long.toString(snapshot.snapshotId()));
        } catch (NoSuchTableException e) {
            return Optional.empty();
        }
    }

    @Override
    public Optional<String> staged(String dataset, String token) {
        try {
            return staged(load(dataset), token).map(snapshot -> Long.toString(snapshot.snapshotId()));
        } catch (NoSuchTableException e) {
            return Optional.empty();
        }
    }

    @Override
    public Published publish(Dataset dataset, Period period, String token) {
        Table table = load(dataset.id());
        Optional<Snapshot> published = published(table, token);
        if (published.isEmpty()) {
            Snapshot staged = staged(table, token).orElseThrow(() -> new Outdated("The staged snapshot has expired."));
            try {
                table.manageSnapshots().cherrypick(staged.snapshotId()).commit();
            } catch (DuplicateWAPCommitException | CherrypickAncestorCommitException e) {
                table.refresh(); // Another instance published it a moment ago.
            } catch (ValidationException e) {
                throw new Outdated(e.getMessage());
            }
            published = published(table, token);
        }
        return describe(table, dataset, period, published.orElseThrow().snapshotId());
    }

    @Override
    public Published describe(Dataset dataset, Period period, String snapshot) {
        return describe(load(dataset.id()), dataset, period, Long.parseLong(snapshot));
    }

    @Override
    public void close() throws IOException {
        if (catalog instanceof Closeable closeable) {
            closeable.close();
        }
    }

    private static Published describe(Table table, Dataset dataset, Period period, long snapshot) {
        long rows = 0;
        long bytes = 0;
        int files = 0;
        try (CloseableIterable<FileScanTask> tasks = table.newScan().useSnapshot(snapshot)
                .filter(filter(table, dataset.timeColumn(), period)).planFiles()) {
            for (FileScanTask task : tasks) {
                rows += task.file().recordCount();
                bytes += task.file().fileSizeInBytes();
                files++;
            }
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        return new Published(Long.toString(snapshot), rows, bytes, files);
    }

    private static Expression filter(Table table, String column, Period period) {
        if (period.grain() == Grain.DAY) {
            return Expressions.equal(column, period.toString());
        }
        boolean hasZone = ((Types.TimestampType) table.schema().findType(column)).shouldAdjustToUTC();
        return Expressions.and(
                Expressions.greaterThanOrEqual(column, time(period, hasZone)),
                Expressions.lessThan(column, time(period.plus(1), hasZone)));
    }

    private static String time(Period period, boolean hasZone) {
        return hasZone ? period.start().atOffset(ZoneOffset.UTC).toString() : period.start().toString();
    }

    /** A staged snapshot is either copied when it is published, or becomes the current one itself if nothing came between. */
    private static Optional<Snapshot> published(Table table, String token) {
        return StreamSupport.stream(SnapshotUtil.currentAncestors(table).spliterator(), false)
                .filter(snapshot -> token.equals(snapshot.summary().get(PUBLISHED)) || token.equals(snapshot.summary().get(STAGED)))
                .findFirst();
    }

    private static Optional<Snapshot> staged(Table table, String token) {
        return StreamSupport.stream(table.snapshots().spliterator(), false)
                .filter(snapshot -> token.equals(snapshot.summary().get(STAGED))).findFirst();
    }

    private Table load(String dataset) {
        return catalog.loadTable(TableIdentifier.parse(dataset));
    }
}
