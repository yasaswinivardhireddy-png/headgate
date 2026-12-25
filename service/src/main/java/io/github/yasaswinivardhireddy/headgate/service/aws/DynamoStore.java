package io.github.yasaswinivardhireddy.headgate.service.aws;

import static software.amazon.awssdk.services.dynamodb.model.AttributeValue.fromN;
import static software.amazon.awssdk.services.dynamodb.model.AttributeValue.fromS;

import io.github.yasaswinivardhireddy.headgate.model.Partition;
import io.github.yasaswinivardhireddy.headgate.model.PartitionId;
import io.github.yasaswinivardhireddy.headgate.model.Period;
import io.github.yasaswinivardhireddy.headgate.model.State;
import io.github.yasaswinivardhireddy.headgate.port.Store;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.TreeMap;
import java.util.concurrent.ThreadLocalRandom;
import software.amazon.awssdk.services.dynamodb.DynamoDbClient;
import software.amazon.awssdk.services.dynamodb.model.AttributeValue;
import software.amazon.awssdk.services.dynamodb.model.CancellationReason;
import software.amazon.awssdk.services.dynamodb.model.ConditionalCheckFailedException;
import software.amazon.awssdk.services.dynamodb.model.KeysAndAttributes;
import software.amazon.awssdk.services.dynamodb.model.Put;
import software.amazon.awssdk.services.dynamodb.model.TransactWriteItem;
import software.amazon.awssdk.services.dynamodb.model.TransactionCanceledException;
import software.amazon.awssdk.services.dynamodb.model.TransactionConflictException;
import software.amazon.awssdk.services.dynamodb.model.Update;

/**
 * All state in one DynamoDB table. A partition is one item with its record as JSON. The index {@code open} only contains the
 * partitions that wait for something, so finding them stays fast and cheap however large the lake gets.
 */
public final class DynamoStore implements Store {

    static final String INDEX = "open";
    private static final String CAPACITY = "CAPACITY";
    private static final String LANE = "lane:";
    private static final int BATCH = 100;
    private static final int TRIES = 12;
    private static final Duration REMEMBER_WORK = Duration.ofDays(7);

    private final DynamoDbClient dynamo;
    private final String table;
    private final Clock clock;

    public DynamoStore(DynamoDbClient dynamo, String table, Clock clock) {
        this.dynamo = dynamo;
        this.table = table;
        this.clock = clock;
    }

    @Override
    public Optional<Partition> find(PartitionId id) {
        return get(key(id)).map(DynamoStore::partition);
    }

    @Override
    public Map<PartitionId, Partition> find(Collection<PartitionId> ids) {
        Map<PartitionId, Partition> found = new HashMap<>();
        List<Map<String, AttributeValue>> keys = new ArrayList<>(ids.stream().distinct().map(DynamoStore::key).toList());
        while (!keys.isEmpty()) {
            List<Map<String, AttributeValue>> batch = keys.subList(0, Math.min(BATCH, keys.size()));
            Map<String, KeysAndAttributes> request = Map.of(table,
                    KeysAndAttributes.builder().keys(List.copyOf(batch)).consistentRead(true).build());
            batch.clear();
            var response = dynamo.batchGetItem(r -> r.requestItems(request));
            response.responses().getOrDefault(table, List.of()).stream().map(DynamoStore::partition)
                    .forEach(partition -> found.put(partition.id(), partition));
            if (response.unprocessedKeys().containsKey(table)) {
                keys.addAll(response.unprocessedKeys().get(table).keys());
                pause(1);
            }
        }
        return found;
    }

    @Override
    public List<Partition> find(String dataset, Period from, Period to) {
        if (from.compareTo(to) > 0) {
            return List.of(); // DynamoDB takes this for a mistake.
        }
        return dynamo.queryPaginator(r -> r.tableName(table).consistentRead(true)
                .keyConditionExpression("pk = :pk AND sk BETWEEN :from AND :to")
                .expressionAttributeValues(Map.of(":pk", fromS("DATA#" + dataset), ":from", fromS(from.toString()),
                        ":to", fromS(to.toString()))))
                .items().stream().map(DynamoStore::partition).toList();
    }

    @Override
    public Partition save(Partition partition, Capacity capacity) {
        Partition saved = partition.withRevision(partition.revision() + 1);
        Put.Builder put = Put.builder().tableName(table).item(item(saved));
        if (partition.revision() == 0) {
            put.conditionExpression("attribute_not_exists(pk)");
        } else {
            put.conditionExpression("revision = :revision").expressionAttributeValues(Map.of(":revision", number(partition.revision())));
        }
        String work = switch (saved.state()) {
            case RUNNING -> saved.jobRun();
            case CHECKING -> saved.query();
            default -> null;
        };
        for (int attempt = 1; ; attempt++) {
            try {
                if (capacity.vcpu() == 0 && work == null) {
                    Put single = put.build();
                    dynamo.putItem(r -> r.tableName(table).item(single.item()).conditionExpression(single.conditionExpression())
                            .expressionAttributeValues(single.hasExpressionAttributeValues() ? single.expressionAttributeValues() : null));
                } else {
                    List<TransactWriteItem> writes = new ArrayList<>();
                    writes.add(TransactWriteItem.builder().put(put.build()).build());
                    if (capacity.vcpu() != 0) {
                        writes.add(TransactWriteItem.builder().update(change(capacity)).build());
                    }
                    if (work != null) {
                        writes.add(TransactWriteItem.builder().put(p -> p.tableName(table).item(workItem(work, saved.id()))).build());
                    }
                    dynamo.transactWriteItems(r -> r.transactItems(writes));
                }
                return saved;
            } catch (ConditionalCheckFailedException e) {
                throw new Conflict(partition.id());
            } catch (TransactionCanceledException e) {
                List<CancellationReason> reasons = e.cancellationReasons();
                if (failed(reasons, 0)) {
                    throw new Conflict(partition.id());
                }
                if (capacity.vcpu() > 0 && failed(reasons, 1)) {
                    throw new Full();
                }
                if (attempt == TRIES) {
                    throw e;
                }
            } catch (TransactionConflictException e) {
                if (attempt == TRIES) {
                    throw e;
                }
            }
            pause(attempt); // Another transaction changed the capacity at the same moment.
        }
    }

    @Override
    public List<Partition> queued(String lane, int limit) {
        return open("openKey = :key", Map.of(":key", fromS("QUEUE#" + lane)), limit);
    }

    @Override
    public List<Partition> due(Instant now, int limit) {
        return open("openKey = :key AND openAt <= :now", Map.of(":key", fromS("DUE"), ":now", number(now.toEpochMilli())), limit);
    }

    private List<Partition> open(String condition, Map<String, AttributeValue> values, int limit) {
        return dynamo.query(r -> r.tableName(table).indexName(INDEX).limit(limit)
                .keyConditionExpression(condition).expressionAttributeValues(values))
                .items().stream().map(DynamoStore::partition).toList();
    }

    @Override
    public Map<String, Integer> capacityInUse() {
        Map<String, Integer> inUse = new TreeMap<>();
        get(key(CAPACITY)).orElse(Map.of()).forEach((name, value) -> {
            if (name.startsWith(LANE)) {
                inUse.put(name.substring(LANE.length()), Integer.valueOf(value.n()));
            }
        });
        return inUse;
    }

    @Override
    public Optional<PartitionId> findByWork(String jobRunOrQuery) {
        return get(key("WORK#" + jobRunOrQuery)).map(item -> PartitionId.parse(item.get("partition").s()));
    }

    @Override
    public boolean lead(String instance, Duration term) {
        Instant now = clock.instant();
        try {
            dynamo.updateItem(r -> r.tableName(table).key(key("LEADER"))
                    .updateExpression("SET #instance = :me, #until = :until")
                    .conditionExpression("attribute_not_exists(pk) OR #instance = :me OR #until < :now")
                    .expressionAttributeNames(Map.of("#instance", "instance", "#until", "until"))
                    .expressionAttributeValues(Map.of(":me", fromS(instance), ":now", number(now.toEpochMilli()),
                            ":until", number(now.plus(term).toEpochMilli()))));
            return true;
        } catch (ConditionalCheckFailedException e) {
            return false;
        }
    }

    private Optional<Map<String, AttributeValue>> get(Map<String, AttributeValue> key) {
        return Optional.of(dynamo.getItem(r -> r.tableName(table).key(key).consistentRead(true)).item()).filter(item -> !item.isEmpty());
    }

    private Update change(Capacity capacity) {
        Map<String, AttributeValue> values = new HashMap<>(Map.of(":vcpu", number(capacity.vcpu())));
        Update.Builder update = Update.builder().tableName(table).key(key(CAPACITY)).updateExpression("ADD #lane :vcpu, #total :vcpu")
                .expressionAttributeNames(Map.of("#lane", LANE + capacity.lane(), "#total", "total"));
        if (capacity.vcpu() > 0) {
            values.put(":most", number(capacity.limit() - capacity.vcpu()));
            update.conditionExpression("attribute_not_exists(#total) OR #total <= :most");
        }
        return update.expressionAttributeValues(values).build();
    }

    private static Map<String, AttributeValue> item(Partition partition) {
        Map<String, AttributeValue> item = new HashMap<>(key(partition.id()));
        item.put("revision", number(partition.revision()));
        item.put("state", fromS(partition.state().name()));
        item.put("record", fromS(Json.write(partition)));
        if (partition.state() == State.QUEUED) {
            item.put("openKey", fromS("QUEUE#" + partition.lane()));
            item.put("openAt", number(partition.dueAt().toEpochMilli()));
        } else if (partition.lookAt() != null) {
            item.put("openKey", fromS("DUE"));
            item.put("openAt", number(partition.lookAt().toEpochMilli()));
        }
        return item;
    }

    private static Partition partition(Map<String, AttributeValue> item) {
        return Json.read(item.get("record").s(), Partition.class);
    }

    private Map<String, AttributeValue> workItem(String work, PartitionId id) {
        Map<String, AttributeValue> item = new HashMap<>(key("WORK#" + work));
        item.put("partition", fromS(id.toString()));
        item.put("expires", number(clock.instant().plus(REMEMBER_WORK).getEpochSecond()));
        return item;
    }

    private static Map<String, AttributeValue> key(PartitionId id) {
        return Map.of("pk", fromS("DATA#" + id.dataset()), "sk", fromS(id.period().toString()));
    }

    private static Map<String, AttributeValue> key(String name) {
        return Map.of("pk", fromS(name), "sk", fromS("-"));
    }

    private static AttributeValue number(long value) {
        return fromN(Long.toString(value));
    }

    private static boolean failed(List<CancellationReason> reasons, int write) {
        return reasons.size() > write && "ConditionalCheckFailed".equals(reasons.get(write).code());
    }

    private static void pause(int attempt) {
        try {
            Thread.sleep(ThreadLocalRandom.current().nextLong(5L << Math.min(attempt, 6)) + 1);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        }
    }
}
