package io.github.yasaswinivardhireddy.headgate.testkit.bench;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.yasaswinivardhireddy.headgate.model.Dataset;
import io.github.yasaswinivardhireddy.headgate.model.PartitionId;
import java.io.IOException;
import java.net.BindException;
import java.net.ServerSocket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse.BodyHandlers;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ThreadLocalRandom;

/** Several processes of the service, and a client that tries another one when it gets no answer. */
final class Cluster implements AutoCloseable {

    private static final ObjectMapper JSON = new ObjectMapper();
    private static final Duration PATIENCE = Duration.ofMinutes(2);

    private final Path jar;
    private final Map<String, String> environment;
    private final Path logs;
    private final Process[] processes;
    private final int[] ports;
    private final HttpClient http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(1)).build();
    private int starts;

    Cluster(Path jar, int size, Map<String, String> environment, Path logs) throws IOException, InterruptedException {
        this.jar = jar;
        this.environment = environment;
        this.logs = logs;
        this.processes = new Process[size];
        this.ports = new int[size];
        for (int i = 0; i < size; i++) {
            ports[i] = freePort();
            start(i);
        }
        for (int i = 0; i < size; i++) {
            awaitHealthy(i);
        }
    }

    /** Below the ports that the system hands out for connections, so that a new process gets the port of a killed one. */
    private static int freePort() throws IOException {
        while (true) {
            int port = ThreadLocalRandom.current().nextInt(20_000, 32_000);
            try (ServerSocket socket = new ServerSocket(port)) {
                return socket.getLocalPort();
            } catch (BindException e) {
                // Taken. Try another one.
            }
        }
    }

    /** Ends a random process at once, as if its machine had lost power, and starts a new one. */
    void crashOne() throws IOException, InterruptedException {
        int victim = ThreadLocalRandom.current().nextInt(processes.length);
        processes[victim].destroyForcibly().waitFor();
        start(victim);
    }

    void awaitHealthy(int index) throws InterruptedException {
        for (int i = 0; i < 600; i++) {
            try {
                HttpRequest request = HttpRequest.newBuilder(URI.create("http://localhost:" + ports[index] + "/actuator/health/readiness"))
                        .timeout(Duration.ofSeconds(2)).build();
                if (http.send(request, BodyHandlers.ofString()).statusCode() == 200) {
                    return;
                }
            } catch (IOException e) {
                // Not listening yet.
            }
            Thread.sleep(200);
        }
        throw new IllegalStateException("Instance " + index + " does not start. See " + logs);
    }

    private void start(int index) throws IOException {
        List<String> command = List.of(ProcessHandle.current().info().command().orElse("java"), "-Xmx400m",
                "-XX:TieredStopAtLevel=1", "-jar", jar.toString(), "--server.port=" + ports[index]);
        ProcessBuilder builder = new ProcessBuilder(command).redirectErrorStream(true)
                .redirectOutput(ProcessBuilder.Redirect.appendTo(logs.resolve("instance-" + index + "-" + starts++ + ".log").toFile()));
        builder.environment().putAll(environment);
        processes[index] = builder.start();
    }

    void define(Dataset dataset) throws Exception {
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("owner", dataset.owner());
        body.put("grain", dataset.grain());
        body.put("timeColumn", dataset.timeColumn());
        body.put("readyWithinMinutes", dataset.readyWithinMinutes());
        body.put("startFrom", dataset.startFrom().toString());
        body.put("checks", dataset.checks());
        body.put("build", dataset.build());
        define(dataset.id(), JSON.writeValueAsString(body));
    }

    void define(String id, String definition) throws Exception {
        call("PUT", "/v1/datasets/" + id, JSON.readTree(definition).get("owner").asText(), definition);
    }

    void arrived(PartitionId id) throws Exception {
        call("POST", path(id), "ingest", "");
    }

    void rebuild(PartitionId id, String owner) throws Exception {
        call("POST", "/v1/datasets/" + id.dataset() + "/rebuilds", owner,
                "{\"from\":\"%1$s\",\"to\":\"%1$s\"}".formatted(id.period()));
    }

    JsonNode find(PartitionId id) throws Exception {
        return call("GET", path(id), "anyone", null);
    }

    JsonNode get(String path) throws Exception {
        return call("GET", path, "anyone", null);
    }

    private static String path(PartitionId id) {
        return "/v1/datasets/" + id.dataset() + "/periods/" + id.period();
    }

    private JsonNode call(String method, String path, String team, String body) throws Exception {
        long giveUp = System.nanoTime() + PATIENCE.toNanos();
        List<String> failures = new ArrayList<>();
        while (true) {
            int port = ports[ThreadLocalRandom.current().nextInt(ports.length)];
            HttpRequest request = HttpRequest.newBuilder(URI.create("http://localhost:" + port + path))
                    .timeout(Duration.ofSeconds(20)).header("Content-Type", "application/json")
                    .header("x-caller-arn", "arn:aws:sts::000000000000:assumed-role/" + team + "/test")
                    .method(method, body == null ? HttpRequest.BodyPublishers.noBody() : HttpRequest.BodyPublishers.ofString(body)).build();
            try {
                var response = http.send(request, BodyHandlers.ofString());
                if (response.statusCode() < 300) {
                    return JSON.readTree(response.body());
                }
                failures.add(response.statusCode() + " " + response.body());
                if (response.statusCode() < 500) {
                    throw new IllegalStateException(method + " " + path + ": " + failures);
                }
            } catch (IOException e) {
                failures.add(String.valueOf(e)); // That instance was just killed.
            }
            if (System.nanoTime() > giveUp) {
                throw new IllegalStateException(method + " " + path + ": " + failures);
            }
            Thread.sleep(50);
        }
    }

    @Override
    public void close() {
        for (Process process : processes) {
            process.destroyForcibly();
        }
    }
}
