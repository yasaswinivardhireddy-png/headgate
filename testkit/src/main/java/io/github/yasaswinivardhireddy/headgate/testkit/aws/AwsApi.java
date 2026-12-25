package io.github.yasaswinivardhireddy.headgate.testkit.aws;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.json.JsonMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import io.github.yasaswinivardhireddy.headgate.model.PartitionId;
import io.github.yasaswinivardhireddy.headgate.testkit.Oracle;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * The parts of the Glue, EMR Serverless and Athena APIs that are used here. Follows what AWS documents: requests with a known
 * token are not repeated, Glue refuses updates of an outdated version, and events may get lost or arrive twice.
 */
public final class AwsApi implements AutoCloseable {

    /**
     * Probabilities of what goes wrong.
     *
     * @param lostEvent     an event of EMR or Athena never arrives
     * @param repeatedEvent it arrives twice
     */
    public record Faults(double lostEvent, double repeatedEvent, double failedJob, double failedQuery) {

        public static final Faults NONE = new Faults(0, 0, 0, 0);
    }

    /** A job run or a query. */
    public static final class Work {
        final String id;
        final String token;
        final int vcpu;
        final PartitionId output;
        public final Instant startedAt = Instant.now();
        volatile String state = "RUNNING";
        volatile String reason = "";
        volatile List<String> row = List.of();

        private Work(String id, String token, int vcpu, PartitionId output) {
            this.id = id;
            this.token = token;
            this.vcpu = vcpu;
            this.output = output;
        }

        public PartitionId output() {
            return output;
        }
    }

    private static final class ApiError extends RuntimeException {
        final String type;

        ApiError(String type, String message) {
            super(message, null, false, false);
            this.type = type;
        }
    }

    private static final int WORKER_VCPU = 4;
    private static final JsonMapper JSON = new JsonMapper();
    private static final Pattern RUNS = Pattern.compile("/applications/([^/]+)/jobruns(?:/([^/]+))?");
    private static final Pattern QUERIES = Pattern.compile("/query-executions(?:/([^/]+)(/results)?)?");
    private static final Pattern EXECUTORS = Pattern.compile("spark.dynamicAllocation.maxExecutors=(\\d+)");

    private final HttpServer server;
    private final ExecutorService workers = Executors.newCachedThreadPool();
    private final Engine engine;
    private final Faults faults;
    private final Consumer<String> eventBus;
    private final Map<String, ObjectNode> tables = new ConcurrentHashMap<>();
    private final Map<String, Work> work = new ConcurrentHashMap<>();
    private final Map<String, String> tokens = new ConcurrentHashMap<>();
    private final AtomicInteger ids = new AtomicInteger();
    private final List<String> violations = new ArrayList<>();
    private final ConcurrentLinkedQueue<Work> jobs = new ConcurrentLinkedQueue<>();
    private int vcpuInUse;
    private int mostVcpu;

    /** @param eventBus receives the events that EventBridge would send to the queue */
    AwsApi(int port, Engine engine, Faults faults, Consumer<String> eventBus) throws IOException {
        this.engine = engine;
        this.faults = faults;
        this.eventBus = eventBus;
        server = HttpServer.create(new InetSocketAddress(port), 0);
        server.setExecutor(workers);
        server.createContext("/", this::handle);
        server.start();
    }

    /** All jobs that were started. */
    public List<Work> jobs() {
        return List.copyOf(jobs);
    }

    /** Things that must never happen, such as two jobs that write the same partition at the same time. */
    public synchronized List<String> violations() {
        return List.copyOf(violations);
    }

    public synchronized int mostVcpu() {
        return mostVcpu;
    }

    private void handle(HttpExchange exchange) throws IOException {
        String target = exchange.getRequestHeaders().getFirst("X-Amz-Target");
        ObjectNode answer = JSON.createObjectNode();
        int status = 200;
        try {
            byte[] body = exchange.getRequestBody().readAllBytes();
            JsonNode request = body.length == 0 ? JSON.createObjectNode() : JSON.readTree(body);
            String path = exchange.getRequestURI().getPath();
            Matcher run = RUNS.matcher(path);
            Matcher query = QUERIES.matcher(path);
            if (target != null && target.startsWith("AWSGlue.")) {
                glue(target.substring(8), request, answer);
            } else if (run.matches()) {
                emr(run.group(1), run.group(2), request, answer);
            } else if (query.matches()) {
                athena(query.group(1), query.group(2) != null, request, answer);
            } else {
                throw new ApiError("ValidationException", "There is no stand-in for " + path + " " + target);
            }
        } catch (ApiError e) {
            status = 400;
            exchange.getResponseHeaders().add("x-amzn-ErrorType", e.type);
            answer.removeAll().put("__type", e.type).put("Message", e.getMessage()).put("message", e.getMessage());
        } catch (RuntimeException e) {
            e.printStackTrace();
            status = 500;
        }
        byte[] bytes = answer.toString().getBytes(StandardCharsets.UTF_8);
        exchange.getResponseHeaders().add("Content-Type", target == null ? "application/json" : "application/x-amz-json-1.1");
        exchange.sendResponseHeaders(status, bytes.length);
        try (exchange) {
            exchange.getResponseBody().write(bytes);
        }
    }

    private void glue(String action, JsonNode request, ObjectNode answer) {
        String database = request.path("DatabaseName").asText(request.path("Name").asText());
        String name = database + "." + request.path("Name").asText(request.path("TableInput").path("Name").asText());
        switch (action) {
            case "GetDatabase" -> answer.putObject("Database").put("Name", database);
            case "GetTable" -> {
                ObjectNode table = tables.get(name);
                if (table == null) {
                    throw new ApiError("EntityNotFoundException", "Table " + name + " not found.");
                }
                answer.set("Table", table);
            }
            case "CreateTable" -> {
                if (tables.putIfAbsent(name, table(database, request.get("TableInput"), 0)) != null) {
                    throw new ApiError("AlreadyExistsException", "Table " + name + " already exists.");
                }
            }
            case "UpdateTable" -> tables.compute(name, (key, now) -> {
                if (now == null) {
                    throw new ApiError("EntityNotFoundException", "Table " + key + " not found.");
                }
                int version = now.get("VersionId").asInt();
                if (request.has("VersionId") && request.get("VersionId").asInt() != version) {
                    throw new ApiError("ConcurrentModificationException", "Table " + key + " was changed by someone else.");
                }
                return table(database, request.get("TableInput"), version + 1);
            });
            default -> throw new ApiError("InvalidInputException", "Glue has no stand-in for " + action);
        }
    }

    private static ObjectNode table(String database, JsonNode input, int version) {
        double now = System.currentTimeMillis() / 1000.0;
        // Amazon's build of Iceberg relies on the last ones.
        return ((ObjectNode) input.deepCopy()).put("DatabaseName", database).put("VersionId", Integer.toString(version))
                .put("CreateTime", now).put("UpdateTime", now).put("CatalogId", "000000000000")
                .put("IsRegisteredWithLakeFormation", false).put("IsMultiDialectView", false).put("IsMaterializedView", false);
    }

    private void emr(String application, String run, JsonNode request, ObjectNode answer) {
        answer.put("applicationId", application);
        if (run != null) {
            Work job = find(run, "ResourceNotFoundException");
            answer.putObject("jobRun").put("applicationId", application).put("jobRunId", job.id).put("state", job.state)
                    .put("stateDetails", job.reason).put("releaseLabel", "emr-7.14.0");
            return;
        }
        String token = request.path("clientToken").asText();
        if (!token.matches("[A-Za-z0-9._-]{1,64}")) {
            throw new ApiError("ValidationException", "Invalid clientToken");
        }
        JsonNode submit = request.path("jobDriver").path("sparkSubmit");
        List<String> arguments = new ArrayList<>();
        submit.path("entryPointArguments").forEach(argument -> arguments.add(argument.asText()));
        Engine.Job job = new Engine.Job(submit.path("entryPoint").asText(), arguments, submit.path("sparkSubmitParameters").asText());
        String id = tokens.computeIfAbsent("job " + token, key -> {
            Matcher executors = EXECUTORS.matcher(job.settings());
            int vcpu = executors.find() ? WORKER_VCPU * (1 + Integer.parseInt(executors.group(1))) : 0;
            Work started = new Work("run" + ids.incrementAndGet(), token, vcpu, Oracle.output(arguments));
            begin(started);
            workers.execute(() -> perform(started, faults.failedJob(), () -> engine.run(job)));
            return started.id;
        });
        answer.put("jobRunId", id)
                .put("arn", "arn:aws:emr-serverless:us-east-1:000000000000:/applications/" + application + "/jobruns/" + id);
    }

    private void athena(String id, boolean wantsResult, JsonNode request, ObjectNode answer) {
        if (id == null) {
            String token = request.path("ClientRequestToken").asText();
            if (token.length() < 32 || token.length() > 128) {
                throw new ApiError("InvalidRequestException", "ClientRequestToken must have 32 to 128 characters");
            }
            answer.put("QueryExecutionId", tokens.computeIfAbsent("query " + token, key -> {
                Work query = new Work("query" + ids.incrementAndGet(), token, 0, null);
                work.put(query.id, query);
                workers.execute(() -> perform(query, faults.failedQuery(),
                        () -> query.row = engine.query(request.get("QueryString").asText())));
                return query.id;
            }));
            return;
        }
        Work query = find(id, "InvalidRequestException");
        if (wantsResult) {
            ArrayNode rows = answer.putObject("ResultSet").putArray("Rows");
            ArrayNode header = rows.addObject().putArray("Data");
            ArrayNode values = rows.addObject().putArray("Data");
            for (int i = 0; i < query.row.size(); i++) {
                header.addObject().put("VarCharValue", "_col" + i);
                values.addObject().put("VarCharValue", query.row.get(i));
            }
        } else {
            answer.putObject("QueryExecution").put("QueryExecutionId", query.id).putObject("Status")
                    .put("State", query.state.equals("SUCCESS") ? "SUCCEEDED" : query.state).put("StateChangeReason", query.reason);
        }
    }
    private Work find(String id, String error) {
        Work found = work.get(id);
        if (found == null) {
            throw new ApiError(error, id + " not found");
        }
        return found;
    }

    private interface Action {
        void run() throws Exception;
    }

    private synchronized void begin(Work job) {
        for (Work other : jobs) {
            if (other.output.equals(job.output) && other.state.equals("RUNNING")) {
                violations.add("Two jobs write " + job.output + " at the same time");
            }
        }
        work.put(job.id, job);
        jobs.add(job);
        vcpuInUse += job.vcpu;
        mostVcpu = Math.max(mostVcpu, vcpuInUse);
    }

    private void perform(Work started, double failing, Action action) {
        boolean fails = ThreadLocalRandom.current().nextDouble() < failing;
        String end = "SUCCESS";
        try {
            if (!fails || ThreadLocalRandom.current().nextBoolean()) { // Work can fail after it has done everything.
                action.run();
            }
            if (fails) {
                throw new IllegalStateException("lost a node");
            }
        } catch (Exception | AssertionError e) {
            started.reason = String.valueOf(e.getMessage());
            end = "FAILED";
            if (!fails) {
                e.printStackTrace();
            }
            if (e instanceof AssertionError) {
                synchronized (this) {
                    violations.add(e.getMessage());
                }
            }
        }
        synchronized (this) {
            vcpuInUse -= started.vcpu;
            started.state = end;
        }
        report(started);
    }

    private void report(Work ended) {
        ObjectNode event = JSON.createObjectNode().put("version", "0");
        if (ended.output != null) {
            event.put("source", "aws.emr-serverless").put("detail-type", "EMR Serverless Job Run State Change")
                    .putObject("detail").put("jobRunId", ended.id).put("state", ended.state);
        } else {
            event.put("source", "aws.athena").put("detail-type", "Athena Query State Change").putObject("detail")
                    .put("queryExecutionId", ended.id).put("currentState", ended.state.equals("SUCCESS") ? "SUCCEEDED" : ended.state);
        }
        ThreadLocalRandom random = ThreadLocalRandom.current();
        if (random.nextDouble() >= faults.lostEvent()) {
            eventBus.accept(event.toString());
        }
        if (random.nextDouble() < faults.repeatedEvent()) {
            eventBus.accept(event.toString());
        }
    }

    @Override
    public void close() {
        server.stop(0);
        workers.shutdown();
    }
}
