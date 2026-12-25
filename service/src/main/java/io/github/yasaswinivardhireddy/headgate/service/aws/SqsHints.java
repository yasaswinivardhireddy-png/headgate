package io.github.yasaswinivardhireddy.headgate.service.aws;

import io.github.yasaswinivardhireddy.headgate.model.PartitionId;
import io.github.yasaswinivardhireddy.headgate.port.Hints;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import software.amazon.awssdk.services.sqs.SqsClient;
import software.amazon.awssdk.services.sqs.model.SendMessageBatchRequestEntry;

/** Sends one message per partition, so that a partition with a problem does not hold up others. */
public final class SqsHints implements Hints {

    private static final int BATCH = 10;

    private final SqsClient sqs;
    private final String queueUrl;

    public SqsHints(SqsClient sqs, String queueUrl) {
        this.sqs = sqs;
        this.queueUrl = queueUrl;
    }

    @Override
    public void send(Collection<PartitionId> ids) {
        List<PartitionId> all = new ArrayList<>(ids);
        for (int from = 0; from < all.size(); from += BATCH) {
            List<SendMessageBatchRequestEntry> entries = new ArrayList<>();
            for (PartitionId id : all.subList(from, Math.min(from + BATCH, all.size()))) {
                entries.add(SendMessageBatchRequestEntry.builder().id(Integer.toString(entries.size()))
                        .messageBody("{\"partition\":\"" + id + "\"}").build());
            }
            var response = sqs.sendMessageBatch(r -> r.queueUrl(queueUrl).entries(entries));
            if (response.hasFailed()) {
                throw new IllegalStateException("SQS did not take every hint: " + response.failed());
            }
        }
    }
}
