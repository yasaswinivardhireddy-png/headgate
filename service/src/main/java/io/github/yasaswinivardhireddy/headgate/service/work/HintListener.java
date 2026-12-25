package io.github.yasaswinivardhireddy.headgate.service.work;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.json.JsonMapper;
import io.github.yasaswinivardhireddy.headgate.model.PartitionId;
import io.github.yasaswinivardhireddy.headgate.port.Store;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.SmartLifecycle;
import software.amazon.awssdk.services.sqs.SqsClient;
import software.amazon.awssdk.services.sqs.model.Message;

/**
 * Receives hints, and events from EMR and Athena, and looks at the partition that each is about. A message is deleted only
 * afterwards. So if this instance dies, SQS gives the message to another one.
 */
public final class HintListener implements SmartLifecycle {

    private static final Logger LOG = LoggerFactory.getLogger(HintListener.class);
    private static final JsonMapper JSON = new JsonMapper();
    private static final int PARALLEL = 64;
    private static final int BATCH = 10;

    private final SqsClient sqs;
    private final String queueUrl;
    private final Store store;
    private final Consumer<PartitionId> look;
    private final Semaphore free = new Semaphore(PARALLEL);
    // Not virtual threads: until Java 24 they block their carrier in synchronized code, which the AWS SDK and Iceberg have.
    private final ExecutorService workers = Executors.newFixedThreadPool(PARALLEL);
    private volatile boolean isRunning;

    public HintListener(SqsClient sqs, String queueUrl, Store store, Consumer<PartitionId> look) {
        this.sqs = sqs;
        this.queueUrl = queueUrl;
        this.store = store;
        this.look = look;
    }

    @Override
    public void start() {
        isRunning = true;
        Thread.ofPlatform().name("hints").start(this::receive);
    }

    @Override
    public boolean isRunning() {
        return isRunning;
    }

    /** Lets started work finish. */
    @Override
    public void stop() {
        isRunning = false;
        workers.shutdown();
        try {
            workers.awaitTermination(20, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private void receive() {
        while (isRunning) {
            try {
                free.acquire(BATCH); // Takes no more than can be handled soon, so that other instances get the rest.
                List<Message> messages = List.of();
                try {
                    messages = sqs.receiveMessage(r -> r.queueUrl(queueUrl).maxNumberOfMessages(BATCH).waitTimeSeconds(10)).messages();
                } finally {
                    free.release(BATCH - messages.size());
                }
                messages.forEach(message -> workers.execute(() -> handle(message)));
            } catch (InterruptedException e) {
                return;
            } catch (RuntimeException e) {
                if (isRunning) {
                    LOG.warn("Cannot receive hints: {}", e.getMessage());
                    pause();
                }
            }
        }
    }

    private void handle(Message message) {
        try {
            partition(message.body()).ifPresent(look);
            sqs.deleteMessage(r -> r.queueUrl(queueUrl).receiptHandle(message.receiptHandle()));
        } catch (RuntimeException e) {
            LOG.warn("Will be tried again: {}", message.body(), e); // By SQS, which gives up after some times.
        } finally {
            free.release();
        }
    }

    /** Empty for the work of others, and for work whose id is not saved yet. The sweeper finds the latter. */
    private Optional<PartitionId> partition(String body) {
        JsonNode message;
        try {
            message = JSON.readTree(body);
        } catch (JsonProcessingException e) {
            throw new IllegalArgumentException("Not JSON", e);
        }
        if (message.has("partition")) {
            return Optional.of(PartitionId.parse(message.get("partition").asText()));
        }
        JsonNode detail = message.path("detail");
        String work = detail.path("jobRunId").asText(detail.path("queryExecutionId").asText());
        return work.isEmpty() ? Optional.empty() : store.findByWork(work);
    }

    private static void pause() {
        try {
            Thread.sleep(1000);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
