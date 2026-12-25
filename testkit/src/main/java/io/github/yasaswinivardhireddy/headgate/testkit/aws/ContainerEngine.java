package io.github.yasaswinivardhireddy.headgate.testkit.aws;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.json.JsonMapper;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse.BodyHandlers;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermissions;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

/**
 * Runs jobs in the image that EMR Serverless uses, and queries with Trino, on which Athena is built. So jobs, SQL and tables
 * are tested with the real engines, only without AWS around them. Needs Docker on Linux.
 */
public final class ContainerEngine implements Engine, AutoCloseable {

    private static final String SPARK = "public.ecr.aws/emr-serverless/spark/emr-7.14.0:20261117";
    private static final String TRINO = "trinodb/trino:484";
    private static final String TRINO_URL = "http://localhost:8080";
    private static final JsonMapper JSON = new JsonMapper();

    private final Path jar;
    private final Path logs;
    private final HttpClient http = HttpClient.newHttpClient();
    private Map<String, String> catalog;
    private int runs;

    /** @param jar the jobs, whatever path in S3 a dataset names */
    public ContainerEngine(Path jar, Path logs) {
        this.jar = jar.toAbsolutePath();
        this.logs = logs.toAbsolutePath();
    }

    /** @param catalog where Glue and S3 are, as settings of the Iceberg catalog */
    public void start(Map<String, String> catalog, String warehouse) throws Exception {
        this.catalog = new HashMap<>(catalog);
        this.catalog.put("warehouse", warehouse);
        this.catalog.put("catalog-impl", "org.apache.iceberg.aws.glue.GlueCatalog");
        this.catalog.put("io-impl", "org.apache.iceberg.aws.s3.S3FileIO");
        Path properties = Files.createTempFile("lake", ".properties");
        Files.writeString(properties, """
                connector.name=iceberg
                iceberg.catalog.type=glue
                hive.metastore.glue.region=us-east-1
                hive.metastore.glue.endpoint-url=%s
                hive.metastore.glue.aws-access-key=local
                hive.metastore.glue.aws-secret-key=local
                fs.native-s3.enabled=true
                s3.region=us-east-1
                s3.endpoint=%s
                s3.path-style-access=true
                s3.aws-access-key=local
                s3.aws-secret-key=local
                """.formatted(catalog.get("glue.endpoint"), catalog.get("s3.endpoint")));
        Files.setPosixFilePermissions(properties, PosixFilePermissions.fromString("rw-r--r--"));
        execute("trino", List.of("docker", "run", "-d", "--name", "headgate-trino", "--network", "host",
                "-v", properties + ":/etc/trino/catalog/lake.properties:ro", TRINO));
        for (int i = 0; ; i++) {
            try {
                query("SELECT 1");
                return;
            } catch (Exception e) {
                if (i == 120) {
                    throw e;
                }
                Thread.sleep(1000);
            }
        }
    }

    @Override
    public void run(Job job) throws Exception {
        String mainClass = "";
        List<String> settings = new ArrayList<>();
        String[] words = job.settings().split(" ");
        for (int i = 0; i + 1 < words.length; i += 2) {
            if (words[i].equals("--class")) {
                mainClass = words[i + 1];
            } else if (words[i + 1].startsWith("spark.sql.") || words[i + 1].startsWith("spark.jars")) {
                settings.addAll(List.of("--conf", words[i + 1])); // Not the size of the cluster, because there is none.
            }
        }
        spark(mainClass, settings, job.arguments());
    }

    /** Runs a main class of the jobs directly, for example to generate data. */
    public void spark(String mainClass, String... arguments) throws Exception {
        List<String> settings = new ArrayList<>(List.of("--conf", "spark.jars=/usr/share/aws/iceberg/lib/iceberg-spark3-runtime.jar",
                "--conf", "spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
                "--conf", "spark.sql.catalog.lake=org.apache.iceberg.spark.SparkCatalog"));
        catalog.forEach((name, value) -> settings.addAll(List.of("--conf", "spark.sql.catalog.lake." + name + "=" + value)));
        spark(mainClass, settings, Arrays.asList(arguments));
    }

    private void spark(String mainClass, List<String> settings, List<String> arguments) throws Exception {
        List<String> command = new ArrayList<>(List.of("docker", "run", "--rm", "--network", "host",
                "-e", "AWS_ACCESS_KEY_ID=local", "-e", "AWS_SECRET_ACCESS_KEY=local", "-e", "AWS_REGION=us-east-1",
                "-v", jar + ":/jobs/headgate-jobs.jar:ro", "--entrypoint", "/usr/lib/spark/bin/spark-submit", SPARK,
                "--master", "local[2]", "--driver-memory", "2g", "--conf", "spark.sql.shuffle.partitions=8",
                "--conf", "spark.ui.enabled=false", "--conf", "spark.eventLog.enabled=false", "--class", mainClass));
        command.addAll(settings);
        command.add("/jobs/headgate-jobs.jar");
        command.addAll(arguments);
        String name;
        synchronized (this) {
            name = "job-" + ++runs + "-" + mainClass.substring(mainClass.lastIndexOf('.') + 1);
        }
        execute(name, command);
    }

    private void execute(String name, List<String> command) throws Exception {
        Path log = Files.createDirectories(logs).resolve(name + ".log");
        Process process = new ProcessBuilder(command).redirectErrorStream(true).redirectOutput(log.toFile()).start();
        if (!process.waitFor(15, TimeUnit.MINUTES) || process.exitValue() != 0) {
            process.destroyForcibly();
            throw new IllegalStateException(name + " failed. See " + log);
        }
    }

    @Override
    public List<String> query(String sql) throws Exception {
        return rows(sql).get(0);
    }

    public List<List<String>> rows(String sql) throws Exception {
        List<List<String>> rows = new ArrayList<>();
        HttpRequest request = HttpRequest.newBuilder(URI.create(TRINO_URL + "/v1/statement"))
                .header("X-Trino-User", "athena").header("X-Trino-Catalog", "lake").POST(HttpRequest.BodyPublishers.ofString(sql)).build();
        while (true) {
            var response = http.send(request, BodyHandlers.ofString());
            if (response.statusCode() != 200) {
                throw new IllegalStateException("Trino answers " + response.statusCode() + ": " + response.body());
            }
            JsonNode page = JSON.readTree(response.body());
            if (page.has("error")) {
                throw new IllegalStateException(page.get("error").get("message").asText() + " in " + sql);
            }
            page.path("data").forEach(row -> {
                List<String> values = new ArrayList<>();
                row.forEach(value -> values.add(value.asText()));
                rows.add(values);
            });
            if (!page.has("nextUri")) {
                return rows;
            }
            request = HttpRequest.newBuilder(URI.create(page.get("nextUri").asText())).header("X-Trino-User", "athena").build();
        }
    }

    @Override
    public void close() throws Exception {
        execute("trino-log", List.of("docker", "logs", "headgate-trino"));
        execute("trino-stop", List.of("docker", "rm", "-f", "headgate-trino"));
    }
}
