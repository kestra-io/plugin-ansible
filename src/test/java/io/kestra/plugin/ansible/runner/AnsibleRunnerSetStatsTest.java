package io.kestra.plugin.ansible.runner;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import com.fasterxml.jackson.core.type.TypeReference;

import io.kestra.core.junit.annotations.KestraTest;
import io.kestra.core.models.property.Property;
import io.kestra.core.models.tasks.RunnableTaskException;
import io.kestra.core.runners.RunContext;
import io.kestra.core.runners.RunContextFactory;
import io.kestra.core.serializers.JacksonMapper;
import io.kestra.core.utils.IdUtils;
import io.kestra.core.utils.TestsUtils;
import io.kestra.plugin.ansible.runner.AnsibleRunnerTest.MockAnsibleTaskRunner;
import io.kestra.plugin.ansible.runner.models.Inventory;
import io.kestra.plugin.ansible.runner.models.Project;
import io.kestra.plugin.ansible.runner.models.RunnerEnv;

import jakarta.inject.Inject;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.*;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

@KestraTest
class AnsibleRunnerSetStatsTest {

    @Inject
    private RunContextFactory runContextFactory;

    private RunContext newRunContext() {
        var dummyTask = AnsibleRunner.builder().id(IdUtils.create()).type(AnsibleRunner.class.getName()).build();
        return TestsUtils.mockRunContext(runContextFactory, dummyTask, Map.of());
    }

    private static AnsibleRunner.AnsibleRunnerBuilder<?, ?> baseTask(MockAnsibleTaskRunner runner) {
        return AnsibleRunner.builder()
            .id(IdUtils.create())
            .type(AnsibleRunner.class.getName())
            .taskRunner(runner)
            .project(
                Project.builder()
                    .playbook(Property.ofValue("site.yml"))
                    .content(Property.ofValue("- hosts: localhost\n  gather_facts: false\n  tasks: []\n"))
                    .build()
            )
            .inventory(Inventory.builder().content(Property.ofValue("localhost ansible_connection=local\n")).build());
    }

    private static Map<String, Object> statsEvent(Map<String, Object> ok, Map<String, Object> failures, Map<String, Object> artifactData) {
        var eventData = new LinkedHashMap<String, Object>();
        eventData.put("ok", ok);
        eventData.put("changed", Map.of());
        eventData.put("failures", failures);
        eventData.put("dark", Map.of());
        eventData.put("skipped", Map.of());
        if (artifactData != null) {
            eventData.put("artifact_data", artifactData);
        }
        return Map.of("event", "playbook_on_stats", "event_data", eventData);
    }

    @Test
    @SuppressWarnings("unchecked")
    void capturesSetStatsArtifactsInOutputAndResultsJson() throws Exception {
        var artifactData = new LinkedHashMap<String, Object>();
        artifactData.put("deployed_version", "2.4.1");
        artifactData.put("host_count", 3);
        artifactData.put("healthy", true);
        artifactData.put("endpoints", List.of("10.0.1.10", "10.0.1.11"));
        artifactData.put("metadata", Map.of("region", "us-east-1", "tier", 1));

        var runner = MockAnsibleTaskRunner.builder()
            .customEvents(List.of(statsEvent(Map.of("localhost", 2), Map.of(), artifactData)))
            .build();

        var runContext = newRunContext();
        var output = baseTask(runner).build().run(runContext);

        assertNotNull(output.getArtifacts());
        assertThat(output.getArtifacts().get("deployed_version"), is("2.4.1"));
        assertThat(output.getArtifacts().get("host_count"), is(3));
        assertThat(output.getArtifacts().get("healthy"), is(true));
        assertThat(output.getArtifacts().get("endpoints"), is(List.of("10.0.1.10", "10.0.1.11")));
        assertThat(output.getArtifacts().get("metadata"), is(Map.of("region", "us-east-1", "tier", 1)));

        // Verify results.json also includes the full artifacts map
        assertNotNull(output.getResultsUri());
        try (var is = runContext.storage().getFile(output.getResultsUri())) {
            var resultsJson = JacksonMapper.ofJson().readValue(
                new String(is.readAllBytes(), StandardCharsets.UTF_8),
                new TypeReference<Map<String, Object>>() {
                }
            );
            var storedArtifacts = (Map<String, Object>) resultsJson.get("artifacts");
            assertThat(storedArtifacts, is(notNullValue()));
            assertThat(storedArtifacts.get("deployed_version"), is("2.4.1"));
            assertThat(storedArtifacts.get("host_count"), is(3));
            assertThat(storedArtifacts.get("endpoints"), is(List.of("10.0.1.10", "10.0.1.11")));
        }
    }

    @Test
    void emptyWhenPlaybookDoesNotCallSetStats() throws Exception {
        var runner = MockAnsibleTaskRunner.builder()
            .customEvents(List.of(statsEvent(Map.of("localhost", 1), Map.of(), Map.of())))
            .build();

        var output = baseTask(runner).build().run(newRunContext());

        assertNotNull(output.getArtifacts());
        assertTrue(output.getArtifacts().isEmpty());
    }

    @Test
    @SuppressWarnings("unchecked")
    void masksConfiguredRunnerSecretsInSetStatsArtifactsAndResultsJson() throws Exception {
        var secretPassword = "vault-secret-value-9911";
        var secretToken = "ghp_superSecretTokenValue42";
        var inheritedSecret = "env-api-secret-7733";

        var artifactData = new LinkedHashMap<String, Object>();
        artifactData.put("auth_mode", "oauth2");
        artifactData.put("leaked_inline", "Password is " + secretPassword);
        artifactData.put("leaked_env", "Header=" + inheritedSecret);
        artifactData.put("nested", Map.of("header", "Bearer " + secretToken, "items", List.of("safe", secretToken)));

        var runner = MockAnsibleTaskRunner.builder()
            .customEvents(List.of(statsEvent(Map.of("localhost", 1), Map.of(), artifactData)))
            .build();

        var runContext = newRunContext();
        var output = baseTask(runner)
            .env(Property.ofValue(Map.of("SERVICE_API_SECRET", inheritedSecret)))
            .runnerEnv(
                RunnerEnv.builder()
                    .passwords(Property.ofValue(Map.of("^BECOME password:", secretPassword)))
                    .extraVars(Property.ofValue(Map.of("api_token", secretToken)))
                    .build()
            )
            .build()
            .run(runContext);

        // Non-secret field with sensitive-looking name is preserved intact
        assertThat(output.getArtifacts().get("auth_mode"), is("oauth2"));
        // Configured secrets (from runnerEnv and inherited env) are masked at every depth
        assertThat(output.getArtifacts().get("leaked_inline"), is("Password is ***"));
        assertThat(output.getArtifacts().get("leaked_env"), is("Header=***"));
        var nested = (Map<String, Object>) output.getArtifacts().get("nested");
        assertThat(nested.get("header"), is("Bearer ***"));
        assertThat(nested.get("items"), is(List.of("safe", "***")));

        try (var is = runContext.storage().getFile(output.getResultsUri())) {
            var rawJson = new String(is.readAllBytes(), StandardCharsets.UTF_8);
            assertThat(rawJson, not(containsString(secretPassword)));
            assertThat(rawJson, not(containsString(secretToken)));
            assertThat(rawJson, not(containsString(inheritedSecret)));
            assertThat(rawJson, containsString("oauth2"));
        }
    }

    @Test
    @SuppressWarnings("unchecked")
    void preservesSmallArtifactsWhenOnlyStatsExceedsMaxOutputsSize() throws Exception {
        var largeStatsHosts = new LinkedHashMap<String, Object>();
        for (int i = 0; i < 100; i++) {
            largeStatsHosts.put("host-with-a-fairly-long-name-" + i + ".internal.example.com", 1);
        }

        var runner = MockAnsibleTaskRunner.builder()
            .customEvents(
                List.of(
                    statsEvent(largeStatsHosts, Map.of(), Map.of("release", "v2.5.0"))
                )
            )
            .build();

        // Large enough for the base output + small artifacts (~600 bytes), smaller than 100-host stats (~12 KB)
        var output = baseTask(runner)
            .maxOutputsSize(Property.ofValue(2_000L))
            .build()
            .run(newRunContext());

        assertTrue(output.getStats().isEmpty(), "Large stats must be truncated");
        assertThat(output.getArtifacts(), is(Map.of("release", "v2.5.0")));
    }

    @Test
    @SuppressWarnings("unchecked")
    void truncatesOversizedArtifactsInlineWhilePreservingResultsUri() throws Exception {
        var hugeValue = "x".repeat(4_000);
        var runner = MockAnsibleTaskRunner.builder()
            .customEvents(
                List.of(
                    statsEvent(Map.of("localhost", 1), Map.of(), Map.of("blob", hugeValue))
                )
            )
            .build();

        var runContext = newRunContext();
        var output = baseTask(runner)
            .maxOutputsSize(Property.ofValue(1_000L))
            .build()
            .run(runContext);

        assertTrue(output.getArtifacts().isEmpty(), "Oversized inline artifacts must be truncated");
        assertNotNull(output.getResultsUri(), "resultsUri must be preserved");

        try (var is = runContext.storage().getFile(output.getResultsUri())) {
            var resultsJson = JacksonMapper.ofJson().readValue(
                new String(is.readAllBytes(), StandardCharsets.UTF_8),
                new TypeReference<Map<String, Object>>() {
                }
            );
            var storedArtifacts = (Map<String, Object>) resultsJson.get("artifacts");
            assertThat(storedArtifacts.get("blob"), is(hugeValue));
        }
    }

    @Test
    void preservesSetStatsArtifactsOnFailedPlaybookRun() {
        var runner = MockAnsibleTaskRunner.builder()
            .runnerStatus("failed")
            .runnerRc("2")
            .customEvents(
                List.of(
                    Map.of(
                        "event", "runner_on_failed",
                        "event_data", Map.of("host", "localhost", "task", "Fail step", "res", Map.of("msg", "boom"))
                    ),
                    statsEvent(Map.of("localhost", 1), Map.of("localhost", 1), Map.of("checkpoint", "phase-1"))
                )
            )
            .build();

        var ex = assertThrows(RunnableTaskException.class, () -> baseTask(runner).build().run(newRunContext()));
        var output = (AnsibleRunner.Output) ex.getOutput();
        assertNotNull(output);
        assertThat(output.getArtifacts(), is(Map.of("checkpoint", "phase-1")));
    }

    @Test
    @Timeout(value = 3, unit = TimeUnit.MINUTES)
    @SuppressWarnings("unchecked")
    void endToEndSetStatsWithRealAnsibleRunnerContainer() throws Exception {
        var secretToken = "kestra-e2e-secret-token-7788";
        var playbook = """
            - hosts: localhost
              gather_facts: false
              tasks:
                - name: Set initial workflow artifacts
                  ansible.builtin.set_stats:
                    data:
                      deployed_version: "3.1.0"
                      updated_count: 2
                      endpoints:
                        - "10.0.0.1"
                      metadata:
                        env: staging
                      override_me: "initial"
                      optional_note: null
                      echoed_secret: "token={{ api_token }}"

                - name: Aggregate workflow artifacts
                  ansible.builtin.set_stats:
                    data:
                      updated_count: 3
                      endpoints:
                        - "10.0.0.2"
                      metadata:
                        region: eu-west-1
                    aggregate: true

                - name: Overwrite non-aggregated artifact
                  ansible.builtin.set_stats:
                    data:
                      override_me: "final"
                    aggregate: false

                - name: Per-host stat stays scoped and does not pollute global artifacts
                  ansible.builtin.set_stats:
                    data:
                      host_only_stat: "should-not-be-global"
                    per_host: true
            """;

        var runContext = newRunContext();
        var task = AnsibleRunner.builder()
            .id(IdUtils.create())
            .type(AnsibleRunner.class.getName())
            .timeout(Property.ofValue(Duration.ofMinutes(2)))
            .project(Project.builder().content(Property.ofValue(playbook)).build())
            .inventory(Inventory.builder().content(Property.ofValue("localhost ansible_connection=local\n")).build())
            .runnerEnv(RunnerEnv.builder().extraVars(Property.ofValue(Map.of("api_token", secretToken))).build())
            .build();

        var output = task.run(runContext);

        assertThat(output.getStatus(), is("successful"));
        assertThat(output.getRc(), is(0));
        assertNotNull(output.getArtifacts());
        assertThat(output.getArtifacts().get("deployed_version"), is("3.1.0"));
        assertThat(output.getArtifacts().get("updated_count"), is(5));
        assertThat(output.getArtifacts().get("endpoints"), is(List.of("10.0.0.1", "10.0.0.2")));
        assertThat(output.getArtifacts().get("metadata"), is(Map.of("env", "staging", "region", "eu-west-1")));
        assertThat(output.getArtifacts().get("override_me"), is("final"));
        assertTrue(output.getArtifacts().containsKey("optional_note"));
        assertThat(output.getArtifacts().get("optional_note"), is(nullValue()));
        assertThat(output.getArtifacts().get("echoed_secret"), is("token=***"));
        assertThat(output.getArtifacts(), not(hasKey("host_only_stat")));

        try (var is = runContext.storage().getFile(output.getResultsUri())) {
            var rawJson = new String(is.readAllBytes(), StandardCharsets.UTF_8);
            assertThat(rawJson, not(containsString(secretToken)));
            var resultsJson = JacksonMapper.ofJson().readValue(rawJson, new TypeReference<Map<String, Object>>() {
            });
            var storedArtifacts = (Map<String, Object>) resultsJson.get("artifacts");
            assertThat(storedArtifacts.get("deployed_version"), is("3.1.0"));
            assertThat(storedArtifacts.get("updated_count"), is(5));
        }
    }
}
