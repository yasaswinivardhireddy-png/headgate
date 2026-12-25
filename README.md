# Headgate

[![ci](https://github.com/yasaswinivardhireddy-png/headgate/actions/workflows/ci.yml/badge.svg)](https://github.com/yasaswinivardhireddy-png/headgate/actions/workflows/ci.yml)

A headgate decides when water flows from a river into a canal, and lets nothing through that is not fit. This one does that
for the data lake of an advertising platform.

Impressions and clicks arrive every hour. Campaign reports are built from them, and bills from the reports. Someone has to
know when the inputs of a job are complete, run it when there is capacity, check the result before an advertiser is billed
with it, and do all of that again when an hour of clicks is corrected two days later. Teams describe a dataset once, and
Headgate does the rest, with Spark on EMR Serverless, Athena, Iceberg, DynamoDB and SQS.

```mermaid
flowchart LR
  P[Producers] -->|"this hour is complete"| A
  T[Teams] -->|define datasets| A
  subgraph service ["Headgate: Java 21, Spring Boot, on ECS Fargate"]
    A[API]
    C[Controllers<br/>plan, start, check, publish]
  end
  A --> D[(DynamoDB<br/>all state)]
  A -->|hint| Q[[SQS]] --> C
  C <--> D
  C -->|1 start| E[Spark on EMR Serverless] -->|2 hidden snapshot| I[(Iceberg tables<br/>S3, Glue)]
  C -->|3 check| H[Athena] --> I
  C -->|4 publish| I
  E & H -->|"finished (EventBridge)"| Q
  C -->|availability, quality, usability| W[CloudWatch]
```

## Describing a dataset

This is all that the billing team writes ([more examples](examples)):

```json
{
  "owner": "billing",
  "grain": "DAY",
  "timeColumn": "day",
  "readyWithinMinutes": 240,
  "startFrom": "2026-12-20",
  "checks": [
    {"kind": "UNIQUE", "of": "advertiser_id"},
    {"kind": "ALWAYS", "of": "amount_micros >= 0"}
  ],
  "build": {
    "inputs": [
      {"dataset": "ads.campaign_daily", "before": 0, "after": 0},
      {"dataset": "ads.campaigns", "before": 0, "after": 0}
    ],
    "jar": "s3://headgate-code/headgate-jobs.jar",
    "mainClass": "io.github.yasaswinivardhireddy.headgate.jobs.BillingDaily",
    "vcpu": 8, "maxAttempts": 3, "timeoutMinutes": 30
  }
}
```

It works like `make`, for data. A day is built when its inputs are there, and again when one of them changes. There is no
schedule to maintain, no "run the last three days again to be safe", and defining a dataset with an old start date is how a
backfill begins.

## Results

All numbers come from [CI](https://github.com/yasaswinivardhireddy-png/headgate/actions/workflows/ci.yml), on GitHub's 4-core machines.
They have not been measured on AWS: see [what is real and what is emulated](#what-is-real-and-what-is-emulated).

| Question | Result |
|---|---|
| Does it survive crashes? | The service was killed with SIGKILL **40 times** while data arrived, 20% of all events were lost, 20% came twice, and 10% of jobs and checks failed. **Every one of 210 partitions was right in the end**, and every version was published exactly once. |
| Everywhere? | A simulation kills an instance before and after every single call to the outside, at **22,238 points**. Then come 5,000 random lakes with 600,000 jobs in which everything goes wrong at once. All end up as if nothing had happened. |
| Are the bills right? | 5 million impressions and 108,892 clicks become 200 bills with Spark in Amazon's EMR image, and **all 200 equal a query over the raw events**. A corrected hour rebuilds 4 partitions instead of 27, and the new bills are out within a minute. An hour that is delivered twice is stopped. |
| What does it save? | **54% of the compute** compared with building the last three days every night, in simulated months in which 2% of all hours are corrected later ([details](#what-rebuilding-less-saves)). |
| How fast does a job start? | 81 ms (median) and 132 ms (99th percentile) after its last input was announced, at 5 announcements a second. |
| What if the lake grows? | Publishing an hour takes 0.4 s in a table with the metadata of **a petabyte** (1.9 million files), and 0.3 s in one a thousand times smaller. |

## How it works

**Events for speed, stored state for correctness**
([`Controller`](core/src/main/java/io/github/yasaswinivardhireddy/headgate/control/Controller.java)). EventBridge delivers "at least once" for some
services and "best effort" for others, so an event may never decide anything. Every message, whether it comes from a producer,
EMR or Athena, only says which partition to look at. What to do next follows from the state in DynamoDB and from asking EMR,
Athena and Iceberg. A lost event costs a minute, because a sweeper looks at everything that is overdue. A repeated one costs
nothing.

**Exactly once.** Every build has a token, and every step carries it. EMR and Athena answer a second request with the same token
with the first run, and Iceberg stores it in the snapshot. So an instance can die at any point, and the next one simply does the step again. Two
instances cannot overwrite each other, because every write to DynamoDB depends on the revision that was read.

**Nobody sees unchecked data** ([`IcebergLake`](service/src/main/java/io/github/yasaswinivardhireddy/headgate/service/aws/IcebergLake.java)). A job writes a
snapshot that is not part of the table yet. All checks run in one Athena query on exactly that snapshot. If they pass, one
commit publishes it without copying a byte. If not, readers keep the previous version, and the owner decides. Jobs also read
their inputs from the snapshots that were checked, so bad data does not spread, and a result can always be reproduced.

**Capacity is shared fairly** ([`FairShare`](core/src/main/java/io/github/yasaswinivardhireddy/headgate/control/FairShare.java)). The team that uses the least
goes first, and within a team the build that is due first. Backfills take what is left, and no more than half. The limit
cannot be exceeded: capacity is reserved in the same DynamoDB transaction that starts the build.

**Three numbers instead of a hundred dashboards** ([`Inspector`](core/src/main/java/io/github/yasaswinivardhireddy/headgate/monitor/Inspector.java)). For every
dataset: how much was available on time, how much passed its checks, and how much is stored in files that can be read quickly.
When something is late, the reason is given too, however far upstream it is:

```json
{"period": "2026-12-23", "cause": "ads.clicks/2026-12-23T22 has not arrived from ingest."}
```

**Little to operate** ([`HeadgateStack`](infra/src/main/java/io/github/yasaswinivardhireddy/headgate/infra/HeadgateStack.java)). The CDK defines everything. There
are no servers and no clusters: Spark workers exist only while a job runs, and the service itself needs four small Fargate
tasks. Alarms fire when data is late, when nobody handles hints, or when no leader is at work. Callers sign requests with the
role of their team, and only owners can change a dataset.

## How it is tested

The same controller runs in three worlds.

1. **Simulation** ([`World`](testkit/src/main/java/io/github/yasaswinivardhireddy/headgate/testkit/sim/World.java)). All of AWS in memory, with a clock that jumps.
   In it a partition is a number that depends on everything it was built from, so one wrong input anywhere shows in the end. Any
   call may crash, and any other instance may act between two calls. A failure can be repeated from its seed.
2. **Processes** ([`Chaos`](testkit/src/main/java/io/github/yasaswinivardhireddy/headgate/testkit/bench/Chaos.java)). Three real processes of the service against
   DynamoDB Local, ElasticMQ, S3Proxy and a stand-in for Glue, EMR and Athena that loses events. They are killed at random.
   [One set of tests](testkit/src/main/java/io/github/yasaswinivardhireddy/headgate/testkit/StoreContract.java) holds for the store in memory and the one on DynamoDB, so
   the simulation says something about the real thing.
3. **Real engines** ([`EndToEnd`](testkit/src/main/java/io/github/yasaswinivardhireddy/headgate/testkit/bench/EndToEnd.java)). Spark runs in the image that EMR Serverless
   uses, and the checks run on Trino, which Athena is built on.

I also planted 12 bugs to see whether the simulation finds them. It missed 3 at first: one because the test only looked at the
very end, two because the simulated world was too gentle. Now it finds all of them. The kill test found a bug of mine: a source
whose check failed three times in a row stayed failed until its table changed. Checks now wait longer between attempts, and
announcing a period again checks it again.

## What rebuilding less saves

A common way to handle late data is to build the last three days again every night. The
[benchmark](testkit/src/main/java/io/github/yasaswinivardhireddy/headgate/testkit/bench/Replay.java) simulates 20 months of hourly clicks and impressions, of
which some are corrected later, on average after 18 hours. Job sizes and durations are assumptions, and the same for both.

| Hours corrected later | vCPU-hours a month | Three nights | Saved | Corrections that three nights miss |
|---:|---:|---:|---:|---:|
| 0.5% | 1,919 | 5,304 | 64% | 4.8% |
| 1% | 2,118 | 5,304 | 60% | 4.8% |
| 2% | 2,441 | 5,304 | 54% | 3.6% |
| 5% | 3,537 | 5,304 | 33% | 3.6% |

## Try it

Java 21 and Maven are enough. Everything that stands in for AWS is started by the tests.

```bash
mvn package
export BENCH="java -cp testkit/target/headgate-testkit-1.0.0.jar:testkit/target/lib/* io.github.yasaswinivardhireddy.headgate.testkit.bench"
$BENCH.Chaos service/target/headgate.jar testkit/target/native 40 results/chaos.json
$BENCH.EndToEnd service/target/headgate.jar testkit/target/native jobs/target/headgate-jobs.jar examples results/end-to-end.json  # Linux, Docker
```

To deploy it, push the [image](service/Dockerfile) to an ECR repository named `headgate` and run `cdk deploy -c version=1.0.0` in [`infra`](infra).
Then teams call the API:

| | |
|---|---|
| `PUT /v1/datasets/{id}` | define a dataset, or change it |
| `POST /v1/datasets/{id}/periods/{period}` | say that an hour or a day has arrived, or has been corrected |
| `GET /v1/datasets/{id}/periods/{period}` | where it is, what it was built from, what is wrong with it |
| `GET /v1/datasets/{id}/health` | the three numbers, and what is late and why |
| `POST /v1/datasets/{id}/rebuilds` | build a range again, for example after a fix in the job |
| `POST /v1/datasets/{id}/periods/{period}/acceptance` | publish a period although a check failed |

| Module | What is in it |
|---|---|
| [`core`](core) | All decisions, in plain Java without a framework or an AWS client |
| [`service`](service) | API and controllers, and the adapters for DynamoDB, SQS, EMR Serverless, Athena and Iceberg |
| [`jobs`](jobs) | Three Spark jobs: valid clicks, campaign reports, bills. And a generator for ad events |
| [`infra`](infra) | The CDK stack, checked with cdk-nag |
| [`testkit`](testkit) | Simulator, stand-in for AWS, and benchmarks |

## What is real and what is emulated

Real: the service and its AWS SDK calls, DynamoDB Local (made by Amazon), Iceberg with every commit it makes, Spark in Amazon's
EMR image, SQL on Trino, and the synthesized CloudFormation. Emulated: SQS (ElasticMQ), S3 (S3Proxy), and Glue, EMR Serverless and
Athena behind a [small server](testkit/src/main/java/io/github/yasaswinivardhireddy/headgate/testkit/aws/AwsApi.java) that follows their documentation. It has not run in an AWS
account. There, every call takes some milliseconds longer, and a cold Spark application needs a minute to start.

## Limits

- Hours and days in UTC, nothing else. A dataset has one partition per period.
- Producers write their tables directly. Checks protect what is built from them, not people who read them before.
- Iceberg sometimes merges metadata while it commits. In a petabyte table, one such publish took 20 s.
- Snapshots must be kept as long as a build may need them. For older periods, announce them again.

[MIT](LICENSE)
