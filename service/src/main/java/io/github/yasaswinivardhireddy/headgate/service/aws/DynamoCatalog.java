package io.github.yasaswinivardhireddy.headgate.service.aws;

import static software.amazon.awssdk.services.dynamodb.model.AttributeValue.fromN;
import static software.amazon.awssdk.services.dynamodb.model.AttributeValue.fromS;

import io.github.yasaswinivardhireddy.headgate.model.Catalog;
import io.github.yasaswinivardhireddy.headgate.model.Dataset;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.function.Supplier;
import software.amazon.awssdk.services.dynamodb.DynamoDbClient;
import software.amazon.awssdk.services.dynamodb.model.AttributeValue;
import software.amazon.awssdk.services.dynamodb.model.Put;
import software.amazon.awssdk.services.dynamodb.model.TransactWriteItem;
import software.amazon.awssdk.services.dynamodb.model.TransactionCanceledException;
import software.amazon.awssdk.services.dynamodb.model.Update;

/**
 * The definitions of all datasets. Every {@link #get()} asks DynamoDB for the current revision, which is one small read, and
 * loads the definitions again only when it has changed. So an instance never works with an outdated catalog, which could
 * make it forget to tell a new dataset about its input.
 */
public final class DynamoCatalog implements Supplier<Catalog> {

    private static final String KEY = "CATALOG";
    private static final String REVISION = "#revision"; // Sorts before all names, so it is read first.

    private record Loaded(long revision, Catalog catalog) {
    }

    private final DynamoDbClient dynamo;
    private final String table;
    private volatile Loaded loaded = new Loaded(0, new Catalog(List.of()));

    public DynamoCatalog(DynamoDbClient dynamo, String table) {
        this.dynamo = dynamo;
        this.table = table;
    }

    @Override
    public Catalog get() {
        Map<String, AttributeValue> item = dynamo.getItem(r -> r.tableName(table).key(key(REVISION)).consistentRead(true)).item();
        long revision = item.isEmpty() ? 0 : Long.parseLong(item.get("revision").n());
        Loaded known = loaded;
        return known.revision() == revision ? known.catalog() : load().catalog();
    }

    /** Adds or replaces a dataset, unless the catalog would contradict itself with it. */
    public void save(Dataset dataset) {
        while (true) {
            Loaded now = load();
            now.catalog().with(dataset);
            Put put = Put.builder().tableName(table)
                    .item(Map.of("pk", fromS(KEY), "sk", fromS(dataset.id()), "record", fromS(Json.write(dataset)))).build();
            Update count = Update.builder().tableName(table).key(key(REVISION)).updateExpression("SET revision = :next")
                    .conditionExpression(now.revision() == 0 ? "attribute_not_exists(pk)" : "revision = :now")
                    .expressionAttributeValues(now.revision() == 0 ? Map.of(":next", number(1))
                            : Map.of(":now", number(now.revision()), ":next", number(now.revision() + 1))).build();
            try {
                dynamo.transactWriteItems(r -> r.transactItems(TransactWriteItem.builder().put(put).build(),
                        TransactWriteItem.builder().update(count).build()));
                return;
            } catch (TransactionCanceledException e) {
                if (e.cancellationReasons().stream().noneMatch(reason ->
                        List.of("ConditionalCheckFailed", "TransactionConflict").contains(reason.code()))) {
                    throw e;
                }
                // Someone else changed the catalog. Check again whether the dataset fits in.
            }
        }
    }

    private Loaded load() {
        long revision = 0;
        List<Dataset> datasets = new ArrayList<>();
        for (Map<String, AttributeValue> item : dynamo.queryPaginator(r -> r.tableName(table).consistentRead(true)
                .keyConditionExpression("pk = :pk").expressionAttributeValues(Map.of(":pk", fromS(KEY)))).items()) {
            if (item.get("sk").s().equals(REVISION)) {
                revision = Long.parseLong(item.get("revision").n());
            } else {
                datasets.add(Json.read(item.get("record").s(), Dataset.class));
            }
        }
        Loaded now = new Loaded(revision, new Catalog(datasets));
        loaded = now;
        return now;
    }

    private static Map<String, AttributeValue> key(String name) {
        return Map.of("pk", fromS(KEY), "sk", fromS(name));
    }

    private static AttributeValue number(long value) {
        return fromN(Long.toString(value));
    }
}
