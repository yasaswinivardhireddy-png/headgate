package io.github.yasaswinivardhireddy.headgate.service;

import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.JsonNode;
import io.github.yasaswinivardhireddy.headgate.model.PartitionId;
import io.github.yasaswinivardhireddy.headgate.testkit.aws.LocalAws;
import io.github.yasaswinivardhireddy.headgate.testkit.aws.PretendEngine;
import io.github.yasaswinivardhireddy.headgate.model.Dataset;
import io.github.yasaswinivardhireddy.headgate.model.Dataset.Input;
import io.github.yasaswinivardhireddy.headgate.model.Grain;
import io.github.yasaswinivardhireddy.headgate.testkit.Ads;
import java.time.Duration;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.util.List;
import java.util.function.Predicate;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.SpringBootTest.WebEnvironment;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;

/** The whole service, from a call of the API to data that readers can see. */
@SpringBootTest(webEnvironment = WebEnvironment.RANDOM_PORT)
class ServiceTest {

    private static final LocalDate DAY = LocalDate.now(ZoneOffset.UTC).minusDays(3);
    private static final LocalAws AWS = SharedAws.get();
    private static final PretendEngine LAKE = (PretendEngine) AWS.engine();

    private static final String BILLING = """
            {"owner": "billing", "grain": "DAY", "timeColumn": "at", "readyWithinMinutes": 60, "startFrom": "%s",
             "checks": [{"kind": "UNIQUE", "of": "id"}],
             "build": {"inputs": [{"dataset": "svc.clicks", "before": 0, "after": 0}], "jar": "s3://code/jobs.jar",
                       "mainClass": "BillingDaily", "vcpu": 16, "maxAttempts": 3, "timeoutMinutes": 60}}""".formatted(DAY);

    @Autowired
    private TestRestTemplate http;

    @DynamicPropertySource
    static void connect(DynamicPropertyRegistry registry) {
        AWS.environment().forEach((name, value) -> {
            if (name.startsWith("HEADGATE_")) {
                registry.add(name, () -> value);
            }
        });
        registry.add("headgate.poll-millis", () -> 100);
        AWS.catalogProperties().forEach((name, value) -> registry.add("headgate.catalog[" + name + "]", () -> value));
        registry.add("headgate.catalog[client.credentials-provider]", LocalAws.LocalCredentials.class::getName);
    }

    @BeforeAll
    static void createTables() {
        LAKE.createTable(Ads.source("svc.clicks", Grain.DAY, DAY));
        LAKE.createTable(Ads.built("svc.billing", "billing", Grain.DAY, 16, DAY, new Input("svc.clicks", 0, 0)));
    }

    @Test
    void buildsWhatDependsOnNewDataAndKeepsBadDataAway() throws Exception {
        Dataset clicks = Ads.source("svc.clicks", Grain.DAY, DAY);
        assertThat(put("/v1/datasets/svc.clicks", "ingest", """
                {"owner": "ingest", "grain": "DAY", "timeColumn": "at", "readyWithinMinutes": 60, "startFrom": "%s",
                 "checks": [{"kind": "UNIQUE", "of": "id"}]}""".formatted(DAY)).getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(put("/v1/datasets/svc.billing", "billing", BILLING).getStatusCode()).isEqualTo(HttpStatus.OK);
        PartitionId input = new PartitionId(clicks.id(), clicks.firstPeriod());
        PartitionId output = new PartitionId("svc.billing", clicks.firstPeriod());

        LAKE.write(input, 1, false);
        assertThat(post("/v1/datasets/svc.clicks/periods/" + DAY, "ingest", null).getStatusCode()).isEqualTo(HttpStatus.ACCEPTED);
        JsonNode built = await(output, partition -> partition.get("version").asInt() == 1);
        assertThat(built.get("builtFrom").get(input.toString()).asText()).startsWith("1@");
        assertThat(LAKE.visible(output)).isPresent();
        long first = LAKE.visible(output).orElseThrow();

        LAKE.write(input, 2, true);
        post("/v1/datasets/svc.clicks/periods/" + DAY, "ingest", null);
        JsonNode blocked = await(input, partition -> partition.get("state").asText().equals("BLOCKED"));
        assertThat(blocked.get("problems").get(0).asText()).isEqualTo("id is unique: not for 5 of 1,000 rows");
        assertThat(blocked.get("version").asInt()).isEqualTo(1);

        LAKE.write(input, 3, false);
        post("/v1/datasets/svc.clicks/periods/" + DAY, "ingest", null);
        await(output, partition -> partition.get("version").asInt() == 2);
        assertThat(LAKE.visible(output)).isPresent().get().isNotEqualTo(first);

        JsonNode health = get("/v1/datasets/svc.billing/health").getBody();
        assertThat(health.get("quality").asDouble()).isEqualTo(1);
        assertThat(health.get("late").size()).as("yesterday is due an hour after midnight").isBetween(1, 2);
        assertThat(health.get("late").get(0).get("cause").asText())
                .isEqualTo("svc.clicks/" + DAY.plusDays(1) + " has not arrived from ingest.");
    }

    @Test
    void explainsWhatIsWrongWithARequest() {
        put("/v1/datasets/svc.clicks", "ingest", """
                {"owner": "ingest", "grain": "DAY", "timeColumn": "at", "readyWithinMinutes": 60, "startFrom": "%s"}""".formatted(DAY));

        assertProblem(put("/v1/datasets/svc.other", "ingest", BILLING), HttpStatus.FORBIDDEN, "Only the role billing may do this.");
        assertProblem(put("/v1/datasets/svc.other", "billing", BILLING.replace("svc.clicks", "svc.other")), HttpStatus.BAD_REQUEST,
                "svc.other is built from itself, through [svc.other].");
        assertProblem(put("/v1/datasets/svc.other", "billing", BILLING.replace("16", "4000")), HttpStatus.BAD_REQUEST,
                "All jobs together may use 400 vCPU.");
        assertProblem(post("/v1/datasets/svc.clicks/periods/yesterday", "ingest", null), HttpStatus.BAD_REQUEST,
                "Not a period: yesterday. Write 2026-12-24 or 2026-12-24T05.");
        assertProblem(post("/v1/datasets/svc.clicks/periods/" + DAY + "T05", "ingest", null), HttpStatus.BAD_REQUEST,
                "svc.clicks has one period per day, from " + DAY + " until now.");
        assertProblem(post("/v1/datasets/svc.clicks/periods/" + DAY.plusDays(2) + "/acceptance", "ingest", null), HttpStatus.CONFLICT,
                "svc.clicks/" + DAY.plusDays(2) + " is not blocked, but WAITING.");
        assertProblem(get("/v1/datasets/svc.nothing"), HttpStatus.NOT_FOUND, "There is no svc.nothing.");
    }

    private static void assertProblem(ResponseEntity<JsonNode> response, HttpStatus status, String detail) {
        assertThat(response.getBody().get("detail").asText()).isEqualTo(detail);
        assertThat(response.getStatusCode()).isEqualTo(status);
    }

    private JsonNode await(PartitionId id, Predicate<JsonNode> condition) throws InterruptedException {
        JsonNode partition = null;
        for (long end = System.nanoTime() + Duration.ofSeconds(40).toNanos(); System.nanoTime() < end; Thread.sleep(50)) {
            partition = get("/v1/datasets/" + id.dataset() + "/periods/" + id.period()).getBody();
            if (condition.test(partition)) {
                return partition;
            }
        }
        throw new AssertionError("Still " + partition);
    }

    private ResponseEntity<JsonNode> get(String path) {
        return call(HttpMethod.GET, path, "anyone", null);
    }

    private ResponseEntity<JsonNode> put(String path, String team, String body) {
        return call(HttpMethod.PUT, path, team, body);
    }

    private ResponseEntity<JsonNode> post(String path, String team, String body) {
        return call(HttpMethod.POST, path, team, body);
    }

    private ResponseEntity<JsonNode> call(HttpMethod method, String path, String team, String body) {
        HttpHeaders headers = new HttpHeaders();
        headers.setContentType(MediaType.APPLICATION_JSON);
        headers.setAccept(List.of(MediaType.APPLICATION_JSON, MediaType.APPLICATION_PROBLEM_JSON));
        headers.set("x-caller-arn", "arn:aws:sts::000000000000:assumed-role/" + team + "/test");
        return http.exchange(path, method, new HttpEntity<>(body, headers), JsonNode.class);
    }
}
