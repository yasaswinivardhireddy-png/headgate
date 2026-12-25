package io.github.yasaswinivardhireddy.headgate.testkit.aws;

import io.github.yasaswinivardhireddy.headgate.testkit.aws.AwsApi.Faults;
import java.io.IOException;
import java.io.PrintStream;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.URI;
import java.net.URL;
import java.net.URLClassLoader;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.Map;
import java.util.TreeMap;
import java.util.function.Function;
import org.apache.iceberg.aws.glue.GlueCatalog;
import org.elasticmq.rest.sqs.SQSRestServer;
import org.elasticmq.rest.sqs.SQSRestServerBuilder;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.AwsCredentials;
import software.amazon.awssdk.auth.credentials.AwsCredentialsProvider;
import software.amazon.awssdk.awscore.client.builder.AwsClientBuilder;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.dynamodb.DynamoDbClient;
import software.amazon.awssdk.services.dynamodb.model.BillingMode;
import software.amazon.awssdk.services.dynamodb.model.KeyType;
import software.amazon.awssdk.services.dynamodb.model.ProjectionType;
import software.amazon.awssdk.services.dynamodb.model.ScalarAttributeType;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.sqs.SqsClient;
import software.amazon.awssdk.services.sqs.model.QueueAttributeName;
import software.amazon.dynamodb.services.local.main.ServerRunner;
import software.amazon.dynamodb.services.local.server.DynamoDBProxyServer;

/**
 * A stand-in for AWS in one process, so that everything can be tested without an account. DynamoDB Local comes from AWS, and
 * ElasticMQ and S3Proxy stand in for SQS and S3. The rest is {@link AwsApi}.
 */
public final class LocalAws implements AutoCloseable {

    public static final String TABLE = "headgate";
    public static final String BUCKET = "lake";
    private static final String REGION = "us-east-1";
    private static final String KEY = "local";

    private final Map<String, String> endpoints = new TreeMap<>();
    private final DynamoDBProxyServer dynamoServer;
    private final SQSRestServer sqsServer;
    private final AwsApi api;
    private final GlueCatalog catalog = new GlueCatalog();
    private final DynamoDbClient dynamo;
    private final SqsClient sqs;
    private final String queueUrl;
    private final Engine engine;

    /**
     * @param emulators directory with s3proxy.jar and the native library for DynamoDB Local
     * @param host      name under which other processes reach this one
     * @param engine    made from the Iceberg catalog
     */
    public LocalAws(Path emulators, String host, Function<GlueCatalog, Engine> engine, Faults faults) throws Exception {
        int dynamoPort = freePort();
        int sqsPort = freePort();
        int s3Port = freePort();
        int apiPort = freePort();
        endpoints.put("DYNAMODB", "http://%s:%d".formatted(host, dynamoPort));
        endpoints.put("SQS", "http://%s:%d".formatted(host, sqsPort));
        endpoints.put("S3", "http://%s:%d".formatted(host, s3Port));
        for (String service : new String[] {"GLUE", "EMR_SERVERLESS", "ATHENA"}) {
            endpoints.put(service, "http://%s:%d".formatted(host, apiPort));
        }

        System.setProperty("sqlite4java.library.path", emulators.toString());
        dynamoServer = ServerRunner.createServerFromCommandLineArgs(
                new String[] {"-inMemory", "-sharedDb", "-disableTelemetry", "-port", Integer.toString(dynamoPort)});
        dynamoServer.start();
        dynamo = client(DynamoDbClient.builder(), "DYNAMODB");
        createTable(TABLE);

        sqsServer = SQSRestServerBuilder.withInterface("0.0.0.0").withPort(sqsPort).start();
        sqsServer.waitUntilStarted();
        sqs = client(SqsClient.builder(), "SQS");
        queueUrl = createQueues();

        startS3(emulators.resolve("s3proxy.jar"), s3Port);
        try (S3Client s3 = client(S3Client.builder().forcePathStyle(true), "S3")) {
            s3.createBucket(r -> r.bucket(BUCKET));
        }

        Map<String, String> properties = new HashMap<>(catalogProperties());
        properties.put("warehouse", warehouse());
        properties.put("io-impl", "org.apache.iceberg.aws.s3.S3FileIO");
        properties.put("client.credentials-provider", LocalCredentials.class.getName());
        this.engine = engine.apply(catalog);
        api = new AwsApi(apiPort, this.engine, faults, event -> sqs.sendMessage(r -> r.queueUrl(queueUrl).messageBody(event)));
        catalog.initialize("lake", properties);
    }

    /** The same keys and index as in the infrastructure module. */
    public void createTable(String name) {
        dynamo.createTable(r -> r.tableName(name).billingMode(BillingMode.PAY_PER_REQUEST)
                .attributeDefinitions(
                        a -> a.attributeName("pk").attributeType(ScalarAttributeType.S),
                        a -> a.attributeName("sk").attributeType(ScalarAttributeType.S),
                        a -> a.attributeName("openKey").attributeType(ScalarAttributeType.S),
                        a -> a.attributeName("openAt").attributeType(ScalarAttributeType.N))
                .keySchema(k -> k.attributeName("pk").keyType(KeyType.HASH), k -> k.attributeName("sk").keyType(KeyType.RANGE))
                .globalSecondaryIndexes(i -> i.indexName("open")
                        .keySchema(k -> k.attributeName("openKey").keyType(KeyType.HASH),
                                k -> k.attributeName("openAt").keyType(KeyType.RANGE))
                        .projection(p -> p.projectionType(ProjectionType.ALL))));
    }

    private String createQueues() {
        String dead = sqs.createQueue(r -> r.queueName("headgate-dead")).queueUrl();
        String arn = sqs.getQueueAttributes(r -> r.queueUrl(dead).attributeNames(QueueAttributeName.QUEUE_ARN)).attributes()
                .get(QueueAttributeName.QUEUE_ARN);
        return sqs.createQueue(r -> r.queueName("headgate").attributes(Map.of(QueueAttributeName.VISIBILITY_TIMEOUT, "10",
                QueueAttributeName.REDRIVE_POLICY, "{\"deadLetterTargetArn\":\"" + arn + "\",\"maxReceiveCount\":\"10\"}"))).queueUrl();
    }

    private static void startS3(Path jar, int port) throws Exception {
        Path configuration = Files.createTempFile("s3proxy", ".conf");
        Files.writeString(configuration, """
                s3proxy.endpoint=http://0.0.0.0:%d
                s3proxy.authorization=none
                jclouds.provider=transient-nio2
                jclouds.identity=local
                jclouds.credential=local
                """.formatted(port));
        // A class loader of its own, because it contains other versions of the same libraries.
        URLClassLoader loader = new URLClassLoader(new URL[] {jar.toUri().toURL()}, ClassLoader.getPlatformClassLoader());
        Thread thread = new Thread(() -> {
            try {
                loader.loadClass("org.gaul.s3proxy.Main").getMethod("main", String[].class)
                        .invoke(null, (Object) new String[] {"--properties", configuration.toString()});
            } catch (ReflectiveOperationException e) {
                e.printStackTrace();
            }
        }, "s3proxy");
        PrintStream out = System.out;
        PrintStream err = System.err;
        thread.setContextClassLoader(loader);
        thread.setDaemon(true);
        thread.start();
        for (int i = 0; ; i++) {
            try {
                new Socket("localhost", port).close();
                System.setOut(out); // S3Proxy sends both to its log.
                System.setErr(err);
                return;
            } catch (IOException e) {
                if (i == 150) {
                    throw e;
                }
                Thread.sleep(200);
            }
        }
    }

    /** What the service needs to know to talk to this instead of AWS. */
    public Map<String, String> environment() {
        Map<String, String> environment = new TreeMap<>();
        endpoints.forEach((service, url) -> environment.put("AWS_ENDPOINT_URL_" + service, url));
        environment.putAll(Map.of("AWS_REGION", REGION, "AWS_ACCESS_KEY_ID", KEY, "AWS_SECRET_ACCESS_KEY", KEY,
                "HEADGATE_TABLE", TABLE, "HEADGATE_QUEUE_URL", queueUrl, "HEADGATE_APPLICATION", "local",
                "HEADGATE_JOB_ROLE", "arn:aws:iam::000000000000:role/jobs", "HEADGATE_WAREHOUSE", warehouse()));
        return environment;
    }

    public Map<String, String> catalogProperties() {
        return Map.of("s3.path-style-access", "true", "s3.endpoint", endpoints.get("S3"), "glue.endpoint", endpoints.get("GLUE"),
                "client.region", REGION);
    }

    public String warehouse() {
        return "s3://" + BUCKET + "/warehouse";
    }

    public GlueCatalog catalog() {
        return catalog;
    }

    public DynamoDbClient dynamo() {
        return dynamo;
    }

    public SqsClient sqs() {
        return sqs;
    }

    public String queueUrl() {
        return queueUrl;
    }

    public AwsApi api() {
        return api;
    }

    public Engine engine() {
        return engine;
    }

    /** A client for any service, for example {@code client(AthenaClient.builder(), "ATHENA")}. */
    public <B extends AwsClientBuilder<B, C>, C> C client(B builder, String service) {
        return builder.region(Region.of(REGION)).credentialsProvider(LocalCredentials.create())
                .endpointOverride(URI.create(endpoints.get(service))).build();
    }

    private static int freePort() throws IOException {
        try (ServerSocket socket = new ServerSocket(0)) {
            return socket.getLocalPort();
        }
    }

    @Override
    public void close() throws Exception {
        catalog.close();
        api.close();
        sqs.close();
        dynamo.close();
        sqsServer.stopAndWait();
        dynamoServer.stop();
    }

    /** Iceberg creates it by name. */
    public static final class LocalCredentials implements AwsCredentialsProvider {

        public static LocalCredentials create() {
            return new LocalCredentials();
        }

        @Override
        public AwsCredentials resolveCredentials() {
            return AwsBasicCredentials.create(KEY, KEY);
        }
    }
}