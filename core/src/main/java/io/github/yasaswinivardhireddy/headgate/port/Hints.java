package io.github.yasaswinivardhireddy.headgate.port;

import io.github.yasaswinivardhireddy.headgate.model.PartitionId;
import java.util.Collection;

/** Tells some instance to look at partitions soon. May deliver a hint twice, and in any order. */
public interface Hints {

    void send(Collection<PartitionId> ids);
}
