package io.github.yasaswinivardhireddy.headgate.model;

/** Where a partition is on its way to the people who need it. */
public enum State {
    /** Not started: some input is missing, or nothing has arrived yet. */
    WAITING,
    /** All inputs are there. Waits for capacity. */
    QUEUED,
    /** Capacity is reserved and the job is being handed to EMR. */
    STARTING,
    RUNNING,
    /** Written, but invisible until its checks pass. */
    CHECKING,
    AVAILABLE,
    /** A check failed. Readers keep the previous version. */
    BLOCKED,
    /** The job failed too often. Readers keep the previous version. */
    FAILED;

    public boolean isBusy() {
        return this == QUEUED || this == STARTING || this == RUNNING || this == CHECKING;
    }

    public boolean holdsCapacity() {
        return this == STARTING || this == RUNNING;
    }
}
