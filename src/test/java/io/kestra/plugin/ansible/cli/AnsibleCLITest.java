package io.kestra.plugin.ansible.cli;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.stream.Collectors;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIf;
import org.junit.jupiter.api.io.TempDir;
import org.slf4j.event.Level;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.JsonNode;

import io.kestra.core.junit.annotations.KestraTest;
import io.kestra.core.models.assets.AssetIdentifier;
import io.kestra.core.models.assets.AssetsDeclaration;
import io.kestra.core.models.executions.LogEntry;
import io.kestra.core.models.flows.State;
import io.kestra.core.models.property.Property;
import io.kestra.core.models.tasks.NamespaceFiles;
import io.kestra.core.models.tasks.RunnableTaskException;
import io.kestra.core.queues.QueueFactoryInterface;
import io.kestra.core.queues.QueueInterface;
import io.kestra.core.runners.RunContext;
import io.kestra.core.runners.RunContextFactory;
import io.kestra.core.serializers.JacksonMapper;
import io.kestra.core.storages.NamespaceFactory;
import io.kestra.core.storages.StorageInterface;
import io.kestra.core.tenant.TenantService;
import io.kestra.core.utils.IdUtils;
import io.kestra.core.utils.TestsUtils;
import io.kestra.plugin.ansible.LogAwait;
import io.kestra.plugin.scripts.exec.scripts.models.DockerOptions;
import io.kestra.plugin.scripts.exec.scripts.models.ScriptOutput;
import io.kestra.plugin.scripts.runner.docker.PullPolicy;

import jakarta.inject.Inject;
import jakarta.inject.Named;
import reactor.core.publisher.Flux;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.*;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;

@KestraTest
class AnsibleCLITest {
    private static final String ANSIBLE_IMAGE = "cytopia/ansible:latest-tools";

    @Inject
    private RunContextFactory runContextFactory;

    @Inject
    private StorageInterface storage;

    @Inject
    private NamespaceFactory namespaceFactory;

    @Inject
    private TestAssetManagerFactory assetManagerFactory;

    @Inject
    @Named(QueueFactoryInterface.WORKERTASKLOG_NAMED)
    private QueueInterface<LogEntry> logQueue;

    @Test
    void extractInventoryAssetInputs_shouldParseHostsAsInputsOnly() {
        var inventory = """
            [webservers]
            web1.example.com ansible_user=ubuntu
            web2.example.com

            [webservers:vars]
            ansible_port=22

            [parents:children]
            webservers

            [ungrouped]
            standalone-host # inline comment
            ; full line comment
            invalid:host
            """;

        var inputs = AnsibleCLI.extractInventoryAssetInputs(inventory);

        assertThat(inputs.size(), is(3));
        assertThat(
            inputs.stream().map(AssetIdentifier::id).toList(), contains(
                "web1.example.com",
                "web2.example.com",
                "standalone-host"
            )
        );
        assertThat(
            inputs.stream().map(AssetIdentifier::type).distinct().toList(), contains(
                "io.kestra.plugin.ee.assets.VM"
            )
        );
    }

    @Test
    void extractInventoryAssetInputs_shouldIgnoreEmptyOrVarsOnlyInventory() {
        var inventory = """
            [all:vars]
            ansible_user=ubuntu
            """;

        var inputs = AnsibleCLI.extractInventoryAssetInputs(inventory);

        assertThat(inputs, is(empty()));
    }

    @Test
    void addTypedPlaybookOptions_shouldInjectFlagsCorrectly() throws Exception {
        AnsibleCLI task = AnsibleCLI.builder()
            .id(IdUtils.create())
            .type(AnsibleCLI.class.getName())
            .checkMode(Property.ofValue(true))
            .diff(Property.ofValue(true))
            .limit(Property.ofValue("web;&db"))
            .tags(Property.ofValue(List.of("tag1", "tag2")))
            .skipTags(Property.ofValue(List.of("skip1")))
            .forks(Property.ofValue(10))
            .verbosity(Property.ofValue(3))
            .commands(Property.ofValue(List.of("dummy")))
            .build();

        var runContext = TestsUtils.mockRunContext(runContextFactory, task, Map.of());
        var flags = "--check --diff --limit 'web;&db' --tags 'tag1,tag2' --skip-tags 'skip1' --forks 10 -vvv";

        assertThat(
            task.addTypedPlaybookOptions(runContext, "ansible-playbook site.yml"),
            is("ansible-playbook " + flags + " site.yml")
        );

        assertThat(
            task.addTypedPlaybookOptions(runContext, "ansible all -m ping"),
            is("ansible all -m ping")
        );

        assertThat(
            task.addTypedPlaybookOptions(runContext, "ansible-playbook -i inv site.yml | tee out.log"),
            is("ansible-playbook " + flags + " -i inv site.yml | tee out.log")
        );

        assertThat(
            task.addTypedPlaybookOptions(runContext, "cd playbooks && ansible-playbook site.yml"),
            is("cd playbooks && ansible-playbook " + flags + " site.yml")
        );

        assertThat(
            task.addTypedPlaybookOptions(runContext, "ANSIBLE_FORCE_COLOR=1 ansible-playbook site.yml"),
            is("ANSIBLE_FORCE_COLOR=1 ansible-playbook " + flags + " site.yml")
        );

        assertThat(
            task.addTypedPlaybookOptions(runContext, "ansible-playbook a.yml && ansible-playbook b.yml"),
            is("ansible-playbook " + flags + " a.yml && ansible-playbook " + flags + " b.yml")
        );

        assertThat(
            task.addTypedPlaybookOptions(runContext, "/usr/bin/ansible-playbook site.yml"),
            is("/usr/bin/ansible-playbook " + flags + " site.yml")
        );

        assertThat(
            task.addTypedPlaybookOptions(runContext, "(ansible-playbook site.yml)"),
            is("(ansible-playbook " + flags + " site.yml)")
        );

        var taskWithNewline = AnsibleCLI.builder()
            .id(IdUtils.create())
            .type(AnsibleCLI.class.getName())
            .limit(Property.ofValue("web\ndb"))
            .commands(Property.ofValue(List.of("dummy")))
            .build();
        var runContext2 = TestsUtils.mockRunContext(runContextFactory, taskWithNewline, Map.of());
        assertThrows(IllegalArgumentException.class, () -> taskWithNewline.addTypedPlaybookOptions(runContext2, "ansible-playbook site.yml"));

        var defaultTask = AnsibleCLI.builder()
            .id(IdUtils.create())
            .type(AnsibleCLI.class.getName())
            .commands(Property.ofValue(List.of("dummy")))
            .build();
        var runContext3 = TestsUtils.mockRunContext(runContextFactory, defaultTask, Map.of());
        assertThat(
            defaultTask.addTypedPlaybookOptions(runContext3, "ansible-playbook site.yml"),
            is("ansible-playbook site.yml")
        );
    }

    @Test
    void run_typedPlaybookOptions_areAppliedToRealRun() throws Exception {
        var execute = AnsibleCLI.builder()
            .id(IdUtils.create())
            .type(AnsibleCLI.class.getName())
            .docker(
                DockerOptions.builder()
                    .image("cytopia/ansible:latest-tools")
                    .entryPoint(Collections.emptyList())
                    .build()
            )
            .checkMode(Property.ofValue(true))
            .inputFiles(
                Map.of(
                    "playbook.yml",
                    """
                        ---
                        - hosts: localhost
                          gather_facts: false
                          tasks:
                            - name: Test check mode
                              ansible.builtin.command: echo "changed"
                        """
                )
            )
            .commands(Property.ofValue(List.of("ansible-playbook -i localhost -c local playbook.yml")))
            .build();

        var runContext = TestsUtils.mockRunContext(runContextFactory, execute, Map.of());
        var runOutput = execute.run(runContext);

        assertThat(runOutput.getExitCode(), is(0));

        // In check mode, `command` is skipped (unless it has check_mode: yes)
        assertThat(runOutput.getPlaybooks().getFirst().getPlays().getFirst().getTasks().getFirst().getHosts().getFirst().getStatus(), is("skipped"));
    }

    @Test
    @SuppressWarnings("unchecked")
    void run() throws Exception {
        String envKey = "MY_KEY";
        String envValue = "MY_VALUE";

        AnsibleCLI execute = AnsibleCLI.builder()
            .id(IdUtils.create())
            .type(AnsibleCLI.class.getName())
            .docker(
                DockerOptions.builder()
                    .image("cytopia/ansible:latest-tools")
                    .entryPoint(Collections.emptyList())
                    .build()
            )
            .env(Property.ofExpression(JacksonMapper.ofJson().writeValueAsString(Map.of("{{ inputs.envKey }}", "{{ inputs.envValue }}"))))
            .beforeCommands(Property.ofExpression(JacksonMapper.ofJson().writeValueAsString(List.of("echo {{ workingDir }}"))))
            .commands(
                Property.ofExpression(
                    JacksonMapper.ofJson().writeValueAsString(
                        List.of(
                            "echo \"::{\\\"outputs\\\":{" +
                                "\\\"customEnv\\\":\\\"$" + envKey + "\\\"" +
                                "}}::\"",
                            "ansible --version",
                            "ansible-galaxy collection list | tr -d ' \n' | xargs -0 -I {} echo '::{\"outputs\":{}}::'",
                            "echo {{ workingDir }}"
                        )
                    )
                )
            )
            .build();

        RunContext runContext = TestsUtils.mockRunContext(runContextFactory, execute, Map.of("envKey", envKey, "envValue", envValue));

        ScriptOutput runOutput = execute.run(runContext);

        assertThat(runOutput.getExitCode(), is(0));
        assertThat(runOutput.getVars().get("customEnv"), is(envValue));
    }

    @Test
    @SuppressWarnings("unchecked")
    void run_withPlugin() throws Exception {
        AnsibleCLI execute = AnsibleCLI.builder()
            .id(IdUtils.create())
            .type(AnsibleCLI.class.getName())
            .docker(
                DockerOptions.builder()
                    .image("cytopia/ansible:latest-tools")
                    .entryPoint(Collections.emptyList())
                    .build()
            )
            .inputFiles(
                Map.of(
                    "playbooks/playbook.yml",
                    storage.put(TenantService.MAIN_TENANT, null, URI.create("/" + IdUtils.create() + ".ion"), this.getClass().getClassLoader().getResourceAsStream("playbooks/playbook.yml"))
                        .toString()
                )
            )
            .commands(
                Property.ofValue(
                    List.of(
                        "ansible --version",
                        "ansible-playbook -i localhost -c local playbooks/playbook.yml"
                    )
                )
            )
            .resultsStorage(Property.ofValue(AnsibleCLI.ResultsStorage.INLINE))
            .outputLogFile(Property.ofValue(true))
            .build();

        RunContext runContext = TestsUtils.mockRunContext(runContextFactory, execute, Map.of());

        AnsibleCLI.AnsibleOutput runOutput = execute.run(runContext);

        assertThat(runOutput.getExitCode(), is(0));
        assertThat(runOutput.getOutputFiles().size(), is(1));
        assertThat(runOutput.getOutputFiles().get("log"), is(notNullValue()));

        // Get outputs for 6 tasks
        List<Map<String, Object>> outputs = hostResults(runOutput);
        assertThat(outputs.size(), is(6));

        // Verify output via 'withItems' (First task)
        List<String> resultMessage = ((List<Map<String, Object>>) outputs.getFirst().get("results"))
            .stream()
            .map(map -> (String) map.get("msg"))
            .toList();
        assertThat(resultMessage.size(), is(2));
        assertThat(resultMessage, containsInAnyOrder("another_variable", "a_variable"));

        // Verify output via variable (Fourth task)
        String resultFromVar = (String) ((Map<String, Object>) outputs.get(3).get("myOutput")).get("stdout");
        assertThat(resultFromVar, is("Test output"));

        // Verify output list message (5th task)
        List<String> messages = (List<String>) outputs.get(4).get("msg");
        assertThat(messages.size(), is(2));
        assertThat(messages, containsInAnyOrder("Multiline message : line 1", "Multiline message : line 2"));

        // Verify output list message (6th task)
        List<String> additionalMessages = (List<String>) outputs.get(5).get("msg");
        assertThat(additionalMessages.size(), is(2));
        assertThat(additionalMessages, containsInAnyOrder("Multiline message : line 3", "Multiline message : line 4"));
    }

    // -------------------------------------------------------------------------
    // per-host results are stored once: light inline, full in internal storage (issue #138)
    // -------------------------------------------------------------------------

    private AnsibleCLI.AnsibleOutput runPlaybooks(AnsibleCLI.ResultsStorage resultsStorage, String... playbooks) throws Exception {
        return runPlaybooks(AnsibleCLI.OutputsMode.ALL, resultsStorage, playbooks);
    }

    private AnsibleCLI.AnsibleOutput runPlaybooks(AnsibleCLI.OutputsMode outputsMode, AnsibleCLI.ResultsStorage resultsStorage, String... playbooks) throws Exception {
        var inputFiles = new HashMap<String, String>();
        var commands = new ArrayList<String>();
        for (var playbook : playbooks) {
            inputFiles.put(
                "playbooks/" + playbook, storage.put(
                    TenantService.MAIN_TENANT,
                    null,
                    URI.create("/" + IdUtils.create() + ".ion"),
                    this.getClass().getClassLoader().getResourceAsStream("playbooks/" + playbook)
                ).toString()
            );
            commands.add("ansible-playbook -i localhost -c local playbooks/" + playbook);
        }

        AnsibleCLI execute = AnsibleCLI.builder()
            .id(IdUtils.create())
            .type(AnsibleCLI.class.getName())
            .docker(
                DockerOptions.builder()
                    .image("cytopia/ansible:latest-tools")
                    .entryPoint(Collections.emptyList())
                    .build()
            )
            .outputsMode(Property.ofValue(outputsMode))
            .resultsStorage(Property.ofValue(resultsStorage))
            .inputFiles(inputFiles)
            .commands(Property.ofValue(commands))
            .build();

        return execute.run(TestsUtils.mockRunContext(runContextFactory, execute, Map.of()));
    }

    private String readResultsRaw(URI resultsUri) throws Exception {
        try (var is = storage.get(TenantService.MAIN_TENANT, null, resultsUri)) {
            return new String(is.readAllBytes(), StandardCharsets.UTF_8);
        }
    }

    private JsonNode readResults(URI resultsUri) throws Exception {
        try (InputStream is = storage.get(TenantService.MAIN_TENANT, null, resultsUri)) {
            return JacksonMapper.ofJson().readTree(is);
        }
    }

    @SuppressWarnings("unchecked")
    private static List<Map<String, Object>> loopItems(AnsibleCLI.AnsibleOutput.PlaybookOutput playbook) {
        var result = (Map<String, Object>) playbook.getPlays().getFirst().getTasks().getFirst().getHosts().getFirst().getResult();
        return (List<Map<String, Object>>) result.get("results");
    }

    private static JsonNode firstHostResult(JsonNode playbook) {
        return playbook.get("plays").get(0).get("tasks").get(0).get("hosts").get(0).get("result");
    }

    @Test
    void run_storeMode_keepsLightResultsInline_andFullResultsInStorage() throws Exception {
        var runOutput = runPlaybooks(AnsibleCLI.ResultsStorage.STORE, "playbook-large-loop.yml");

        assertThat(runOutput.getExitCode(), is(0));

        var inlineItems = loopItems(runOutput.getPlaybooks().getFirst());
        assertThat(inlineItems.size(), is(50));
        for (var item : inlineItems) {
            assertThat(Set.of("changed", "failed", "skipped", "unreachable", "rc", "msg").containsAll(item.keySet()), is(true));
        }
        assertThat(runOutput.getVars().containsKey("playbooks"), is(false));

        assertThat(runOutput.getResultsUri(), is(notNullValue()));
        var stored = readResults(runOutput.getResultsUri());
        assertThat(stored.size(), is(1));
        var storedItems = firstHostResult(stored.get(0)).get("results");
        assertThat(storedItems.size(), is(50));
        for (var item : storedItems) {
            assertThat(item.get("stdout").asText(), startsWith("1\n2\n3"));
            assertThat(item.has("stdout_lines"), is(false));
            assertThat(item.has("stderr_lines"), is(false));
        }
    }

    private static void assertNoLinesAtAnyDepth(JsonNode node) {
        if (node.isObject()) {
            assertThat(node.has("stdout_lines"), is(false));
            assertThat(node.has("stderr_lines"), is(false));
        }
        node.forEach(AnsibleCLITest::assertNoLinesAtAnyDepth);
    }

    @Test
    @SuppressWarnings("unchecked")
    void run_storeMode_keepsDebugOutputInlineOnce_withoutLines() throws Exception {
        var runOutput = runPlaybooks(AnsibleCLI.ResultsStorage.STORE, "playbook-debug-outputs.yml");

        var tasks = runOutput.getPlaybooks().getFirst().getPlays().getFirst().getTasks();

        var varResult = (Map<String, Object>) tasks.get(1).getHosts().getFirst().getResult();
        var myOutput = (Map<String, Object>) varResult.get("myOutput");
        assertThat(myOutput.get("stdout"), is("Test output"));
        assertThat(myOutput.containsKey("stdout_lines"), is(false));
        assertThat(myOutput.containsKey("stderr_lines"), is(false));
        assertThat(varResult.keySet().stream().noneMatch(k -> k.startsWith("_ansible_")), is(true));

        var listResult = (Map<String, Object>) tasks.get(2).getHosts().getFirst().getResult();
        assertThat(listResult.get("msg"), is(List.of("line 1", "line 2")));

        assertNoLinesAtAnyDepth(readResults(runOutput.getResultsUri()));
    }

    @Test
    @SuppressWarnings("unchecked")
    void run_storeMode_capsLargeDebugValueInline_andKeepsItWholeInStorage() throws Exception {
        var runOutput = runPlaybooks(AnsibleCLI.ResultsStorage.STORE, "playbook-debug-large-value.yml");

        assertThat(runOutput.getExitCode(), is(0));

        var tasks = runOutput.getPlaybooks().getFirst().getPlays().getFirst().getTasks();

        var inline = (String) ((Map<String, Object>) tasks.get(1).getHosts().getFirst().getResult()).get("big");
        assertThat(inline, startsWith("x".repeat(64 * 1024)));
        assertThat(inline, endsWith("... (truncated, full value in `resultsUri`)"));
        assertThat(inline.length(), lessThan(64 * 1024 + 100));

        // a small debug value keeps its value untouched
        var small = (Map<String, Object>) tasks.get(2).getHosts().getFirst().getResult();
        assertThat(small.get("msg"), is("small"));

        var storedBig = readResults(runOutput.getResultsUri()).get(0).get("plays").get(0).get("tasks").get(1)
            .get("hosts").get(0).get("result").get("big").asText();
        assertThat(storedBig.length(), is(4 * 1024 * 1024));
    }

    @Test
    @SuppressWarnings("unchecked")
    void run_storeMode_truncatesLargeNonStringMsgOfNonDebugTasksAsJson() throws Exception {
        var runOutput = runPlaybooks(AnsibleCLI.ResultsStorage.STORE, "playbook-debug-outputs.yml");

        var failed = (Map<String, Object>) runOutput.getPlaybooks().getFirst().getPlays().getFirst().getTasks().get(3)
            .getHosts().getFirst().getResult();

        var msg = (String) failed.get("msg");
        assertThat(msg, startsWith("[0, 1, 2, 3"));
        assertThat(msg, endsWith("... (truncated)"));
        assertThat(msg.length(), lessThan(1100));
    }

    @Test
    void run_explicitModeWithStoreMode_neverExposesTheSecretInlineOrStored() throws Exception {
        var runOutput = runPlaybooks(AnsibleCLI.OutputsMode.EXPLICIT, AnsibleCLI.ResultsStorage.STORE, "playbook-explicit-secret.yml");

        assertThat(runOutput.getResultsUri(), is(notNullValue()));
        var stored = JacksonMapper.ofJson().writeValueAsString(readResults(runOutput.getResultsUri()));
        assertThat(stored, containsString("Print the registered secret"));
        assertThat(stored, not(containsString("hunter2-secret-token")));

        var inline = JacksonMapper.ofJson().writeValueAsString(runOutput.getPlaybooks());
        assertThat(inline, not(containsString("hunter2-secret-token")));
        assertThat(JacksonMapper.ofJson().writeValueAsString(runOutput.getVars()), not(containsString("hunter2-secret-token")));
    }

    @Test
    void run_storeMode_resultsFileIsIndented() throws Exception {
        var runOutput = runPlaybooks(AnsibleCLI.ResultsStorage.STORE, "playbook-large-loop.yml");

        var raw = readResultsRaw(runOutput.getResultsUri());
        assertThat(raw, startsWith("[\n  {"));
        assertThat(raw, containsString("\n    \"plays\": ["));
        assertThat(JacksonMapper.ofJson().readTree(raw).size(), is(1));
    }

    @Test
    void run_inlineMode_keepsFullResultsInline_withoutLines() throws Exception {
        var runOutput = runPlaybooks(AnsibleCLI.ResultsStorage.INLINE, "playbook-large-loop.yml");

        assertThat(runOutput.getExitCode(), is(0));
        assertThat(runOutput.getResultsUri(), is(nullValue()));

        var inlineItems = loopItems(runOutput.getPlaybooks().getFirst());
        assertThat(inlineItems.size(), is(50));
        for (var item : inlineItems) {
            assertThat((String) item.get("stdout"), startsWith("1\n2\n3"));
            assertThat(item.containsKey("stdout_lines"), is(false));
            assertThat(item.containsKey("stderr_lines"), is(false));
        }
    }

    @Test
    @SuppressWarnings("unchecked")
    void run_storeMode_failedResultCarriesTheStderrTail() throws Exception {
        var runOutput = runPlaybooks(AnsibleCLI.ResultsStorage.STORE, "playbook-command-failure.yml");

        var task = runOutput.getPlaybooks().getFirst().getPlays().getFirst().getTasks().getFirst();
        var result = (Map<String, Object>) task.getHosts().getFirst().getResult();

        assertThat(task.getHosts().getFirst().getStatus(), is("ignored"));
        assertThat(result.get("rc"), is(3));
        assertThat((String) result.get("stderr"), containsString("disk quota exceeded"));
        assertThat(result.containsKey("stdout"), is(false));
        assertThat(result.containsKey("cmd"), is(false));
    }

    @Test
    void run_storeMode_multipleCommandsShareOneResultsFile() throws Exception {
        var runOutput = runPlaybooks(AnsibleCLI.ResultsStorage.STORE, "playbook.yml", "playbook-large-loop.yml");

        assertThat(runOutput.getPlaybooks().size(), is(2));

        var stored = readResults(runOutput.getResultsUri());
        assertThat(stored.size(), is(2));
        assertThat(stored.get(0).get("plays").get(0).get("tasks").size(), is(6));
        assertThat(firstHostResult(stored.get(1)).get("results").size(), is(50));
    }

    @Test
    @SuppressWarnings("unchecked")
    void run_allMode_declaredOutputsLandInVarsOutputs() throws Exception {
        var runOutput = runPlaybooks(AnsibleCLI.ResultsStorage.STORE, "playbook-explicit-outputs.yml");

        var declared = (Map<String, Object>) runOutput.getVars().get("outputs");
        assertThat(declared.get("records_updated"), is(3));
        assertThat(declared.get("skipped_status"), is("skipped"));
        assertThat(runOutput.getPlaybooks().size(), is(1));
    }

    @Test
    void run_failedCommand_exposesPlaybooksAndResultsUriOnTheFailedAttempt() throws Exception {
        AnsibleCLI execute = AnsibleCLI.builder()
            .id(IdUtils.create())
            .type(AnsibleCLI.class.getName())
            .docker(
                DockerOptions.builder()
                    .image("cytopia/ansible:latest-tools")
                    .entryPoint(Collections.emptyList())
                    .build()
            )
            .inputFiles(
                Map.of(
                    "playbook.yml",
                    """
                        ---
                        - hosts: localhost
                          gather_facts: false
                          tasks:
                            - name: Fail with a reason on stderr
                              ansible.builtin.shell: echo "disk quota exceeded" >&2; exit 3
                        """
                )
            )
            .commands(Property.ofValue(List.of("ansible-playbook -i localhost -c local playbook.yml")))
            .build();

        var e = assertThrows(
            RunnableTaskException.class,
            () -> execute.run(TestsUtils.mockRunContext(runContextFactory, execute, Map.of()))
        );

        var output = (AnsibleCLI.AnsibleOutput) e.getOutput();
        assertThat(output.getExitCode(), is(not(0)));
        assertThat(output.getResultsUri(), is(notNullValue()));
        assertThat(output.getPlaybooks().size(), is(1));
        assertThat(readResults(output.getResultsUri()).get(0).get("plays").get(0).get("tasks").size(), is(1));
    }

    // issue #126: the outputs/playbooks payload must transit through a file, never a single
    // stdout line (which stalls the task runner's line-oriented log pipeline for minutes on a
    // large host set), and per-host results must not be duplicated in that file.
    @SuppressWarnings("unchecked")
    private static List<Map<String, Object>> hostResults(AnsibleCLI.AnsibleOutput output) {
        return output.getPlaybooks().stream()
            .flatMap(playbook -> playbook.getPlays().stream())
            .flatMap(play -> play.getTasks().stream())
            .flatMap(task -> task.getHosts().stream())
            .map(host -> (Map<String, Object>) host.getResult())
            .toList();
    }

    @Test
    @SuppressWarnings("unchecked")
    void run_writesOutputsToFile_notStdout_andDoesNotDuplicatePerHostResults() throws Exception {
        AnsibleCLI execute = AnsibleCLI.builder()
            .id(IdUtils.create())
            .type(AnsibleCLI.class.getName())
            .docker(
                DockerOptions.builder()
                    .image("cytopia/ansible:latest-tools")
                    .entryPoint(Collections.emptyList())
                    .build()
            )
            .inputFiles(
                Map.of(
                    "playbooks/playbook.yml", storage.put(
                        TenantService.MAIN_TENANT,
                        null,
                        URI.create("/" + IdUtils.create() + ".ion"),
                        this.getClass().getClassLoader().getResourceAsStream("playbooks/playbook.yml")
                    ).toString()
                )
            )
            .commands(
                Property.ofValue(
                    List.of(
                        // the callback writes its payload to "kestra-outputs-0.json" in the working
                        // dir (env var set by AnsibleCLI); copy it under another name so the test can
                        // inspect exactly what was written without racing AnsibleCLI's own read of the
                        // original (declaring the original itself as an output file would have the
                        // task runner upload-and-remove it before AnsibleCLI reads it back)
                        "ansible-playbook -i localhost -c local playbooks/playbook.yml && cp kestra-outputs-0.json kestra-outputs-0-copy.json"
                    )
                )
            )
            .outputFiles(Property.ofValue(List.of("kestra-outputs-0-copy.json")))
            .build();

        RunContext runContext = TestsUtils.mockRunContext(runContextFactory, execute, Map.of());

        AnsibleCLI.AnsibleOutput runOutput = execute.run(runContext);

        assertThat(runOutput.getExitCode(), is(0));

        URI outputsFileUri = runOutput.getOutputFiles().get("kestra-outputs-0-copy.json");
        assertThat(
            "the kestra_logger callback must write its payload to a file instead of printing it to stdout (issue #126)",
            outputsFileUri, is(notNullValue())
        );

        Map<String, Object> filePayload;
        try (InputStream is = storage.get(TenantService.MAIN_TENANT, null, outputsFileUri)) {
            filePayload = JacksonMapper.ofJson().readValue(is, new TypeReference<>() {
            });
        }

        // per-host results live only under "playbooks" in the file; "outputs" only carries the values
        // declared through the kestra module, so it never duplicates a host result
        assertThat(filePayload.get("outputs"), is(Map.of()));
        assertThat(filePayload.get("playbooks"), is(instanceOf(List.class)));

        // the typed playbooks hold the 6 tasks x 1 host from the playbook, and vars carries neither copy
        assertThat(hostResults(runOutput).size(), is(6));
        assertThat(runOutput.getVars().containsKey("playbooks"), is(false));
        assertThat(runOutput.getVars().get("outputs"), is(Map.of()));
    }

    @Test
    @SuppressWarnings("unchecked")
    void run_withExplicitOutputs_logFailureDetails() throws Exception {
        AnsibleCLI.AnsibleOutput defaults = runExplicitFailureDetails(false);
        AnsibleCLI.AnsibleOutput enabled = runExplicitFailureDetails(true);

        assertThat(defaults.getExitCode(), is(0));
        assertThat(enabled.getExitCode(), is(0));

        String defaultJson = JacksonMapper.ofJson().writeValueAsString(defaults.getPlaybooks());
        String enabledJson = JacksonMapper.ofJson().writeValueAsString(enabled.getPlaybooks());

        // By default, failure details remain redacted in EXPLICIT mode.
        assertThat(defaultJson, not(containsString("FAILURE_DETAIL_CANARY_721")));
        assertThat(defaultJson, not(containsString("\"rc\":7")));

        // When enabled, the ordinary failure includes its return code and stderr.
        assertThat(enabledJson, containsString("FAILURE_DETAIL_CANARY_721"));
        assertThat(enabledJson, containsString("\"rc\":7"));
        assertThat(enabledJson, not(containsString("STDERR_PREFIX_CANARY_319")));
        // no_log must continue to protect the hidden failure, even when details are enabled.
        assertThat(enabledJson, not(containsString("NO_LOG_CANARY_842")));
        assertThat(enabledJson, not(containsString("\"rc\":9")));
    }

    @Test
    void run_withExplicitOutputs_logFailureDetails_loopItems() throws Exception {
        AnsibleCLI.AnsibleOutput enabled = runExplicitFailureDetails(
            true,
            "playbook-explicit-loop-failure-details.yml"
        );

        assertThat(enabled.getExitCode(), is(0));

        String json = JacksonMapper.ofJson().writeValueAsString(enabled.getPlaybooks());

        assertThat(json, containsString("LOOP_FAILURE_DETAIL_CANARY_001"));
        assertThat(json, containsString("LOOP_FAILURE_DETAIL_CANARY_050"));
        assertThat(json, not(containsString("LOOP_FAILURE_DETAIL_CANARY_051")));
        assertThat(json, not(containsString("NO_LOG_LOOP_CANARY_842")));
    }

    private AnsibleCLI.AnsibleOutput runExplicitFailureDetails(boolean enabled) throws Exception {
        return runExplicitFailureDetails(enabled, "playbook-explicit-failure-details.yml");
    }

    private AnsibleCLI.AnsibleOutput runExplicitFailureDetails(
        boolean enabled,
        String playbook) throws Exception {

        AnsibleCLI execute = AnsibleCLI.builder()
            .id(IdUtils.create())
            .type(AnsibleCLI.class.getName())
            .docker(
                DockerOptions.builder()
                    .image(ANSIBLE_IMAGE)
                    .entryPoint(Collections.emptyList())
                    .build()
            )
            .outputsMode(Property.ofValue(AnsibleCLI.OutputsMode.EXPLICIT))
            .logFailureDetails(Property.ofValue(enabled))
            .inputFiles(
                Map.of(
                    "playbooks/" + playbook, storage.put(
                        TenantService.MAIN_TENANT,
                        null,
                        URI.create("/" + IdUtils.create() + ".ion"),
                        this.getClass().getClassLoader()
                            .getResourceAsStream("playbooks/" + playbook)
                    ).toString()
                )
            )
            .commands(
                Property.ofValue(
                    List.of(
                        "ansible-playbook -i localhost -c local playbooks/" + playbook
                    )
                )
            )
            .build();

        RunContext runContext = TestsUtils.mockRunContext(runContextFactory, execute, Map.of());
        return execute.run(runContext);
    }

    @Test
    @SuppressWarnings("unchecked")
    void run_withExplicitOutputs() throws Exception {
        AnsibleCLI execute = AnsibleCLI.builder()
            .id(IdUtils.create())
            .type(AnsibleCLI.class.getName())
            .docker(
                DockerOptions.builder()
                    .image("cytopia/ansible:latest-tools")
                    .entryPoint(Collections.emptyList())
                    .build()
            )
            .outputsMode(Property.ofValue(AnsibleCLI.OutputsMode.EXPLICIT))
            .inputFiles(
                Map.of(
                    "playbooks/playbook-explicit-outputs.yml", storage.put(
                        TenantService.MAIN_TENANT,
                        null,
                        URI.create("/" + IdUtils.create() + ".ion"),
                        this.getClass().getClassLoader().getResourceAsStream("playbooks/playbook-explicit-outputs.yml")
                    ).toString()
                )
            )
            .commands(
                Property.ofValue(
                    List.of(
                        "ansible-playbook -i localhost -c local playbooks/playbook-explicit-outputs.yml"
                    )
                )
            )
            .build();

        RunContext runContext = TestsUtils.mockRunContext(runContextFactory, execute, Map.of());

        AnsibleCLI.AnsibleOutput runOutput = execute.run(runContext);

        assertThat(runOutput.getExitCode(), is(0));

        // only the values declared via the kestra module are exposed
        Object outputs = runOutput.getVars().get("outputs");
        assertThat(outputs, is(instanceOf(Map.class)));
        Map<String, Object> declared = (Map<String, Object>) outputs;
        assertThat(declared.keySet(), containsInAnyOrder("records_updated", "skipped_status"));
        assertThat(declared.get("records_updated"), is(3));
        assertThat(declared.get("skipped_status"), is("skipped"));

        // the sensitive value never reaches the outputs
        assertThat(JacksonMapper.ofJson().writeValueAsString(runOutput.getVars()), not(containsString("super-secret-value")));

        // structured playbooks keep names and statuses, payloads are redacted
        List<AnsibleCLI.AnsibleOutput.PlaybookOutput> playbooks = runOutput.getPlaybooks();
        assertThat(playbooks.size(), is(1));
        List<AnsibleCLI.AnsibleOutput.TaskOutput> tasks = playbooks.getFirst().getPlays().getFirst().getTasks();
        assertThat(tasks.size(), is(4));
        assertThat(tasks.get(2).getHosts().getFirst().getStatus(), is("skipped"));
        for (AnsibleCLI.AnsibleOutput.TaskOutput t : tasks) {
            Map<String, Object> result = (Map<String, Object>) t.getHosts().getFirst().getResult();
            assertThat(result.keySet(), contains("changed"));
        }
    }

    @Test
    @SuppressWarnings("unchecked")
    void run_withExplicitOutputs_loopIsNotCollected() throws Exception {
        AnsibleCLI execute = AnsibleCLI.builder()
            .id(IdUtils.create())
            .type(AnsibleCLI.class.getName())
            .docker(
                DockerOptions.builder()
                    .image("cytopia/ansible:latest-tools")
                    .entryPoint(Collections.emptyList())
                    .build()
            )
            .outputsMode(Property.ofValue(AnsibleCLI.OutputsMode.EXPLICIT))
            .inputFiles(
                Map.of(
                    "playbooks/playbook-explicit-loop.yml", storage.put(
                        TenantService.MAIN_TENANT,
                        null,
                        URI.create("/" + IdUtils.create() + ".ion"),
                        this.getClass().getClassLoader().getResourceAsStream("playbooks/playbook-explicit-loop.yml")
                    ).toString()
                )
            )
            .commands(
                Property.ofValue(
                    List.of(
                        "ansible-playbook -i localhost -c local playbooks/playbook-explicit-loop.yml"
                    )
                )
            )
            .build();

        RunContext runContext = TestsUtils.mockRunContext(runContextFactory, execute, Map.of());

        AnsibleCLI.AnsibleOutput runOutput = execute.run(runContext);

        // a looped kestra task runs fine, but declared outputs are not collected
        assertThat(runOutput.getExitCode(), is(0));
        Object outputs = runOutput.getVars().get("outputs");
        assertThat(outputs, is(instanceOf(Map.class)));
        assertThat(((Map<String, Object>) outputs).isEmpty(), is(true));
    }

    @Test
    @SuppressWarnings("unchecked")
    void run_withExplicitOutputs_keepsErrorMessageOnFailure() throws Exception {
        AnsibleCLI execute = AnsibleCLI.builder()
            .id(IdUtils.create())
            .type(AnsibleCLI.class.getName())
            .docker(
                DockerOptions.builder()
                    .image("cytopia/ansible:latest-tools")
                    .entryPoint(Collections.emptyList())
                    .build()
            )
            .outputsMode(Property.ofValue(AnsibleCLI.OutputsMode.EXPLICIT))
            .inputFiles(
                Map.of(
                    "playbooks/playbook-explicit-failure.yml", storage.put(
                        TenantService.MAIN_TENANT,
                        null,
                        URI.create("/" + IdUtils.create() + ".ion"),
                        this.getClass().getClassLoader().getResourceAsStream("playbooks/playbook-explicit-failure.yml")
                    ).toString()
                )
            )
            .commands(
                Property.ofValue(
                    List.of(
                        "ansible-playbook -i localhost -c local playbooks/playbook-explicit-failure.yml"
                    )
                )
            )
            .build();

        RunContext runContext = TestsUtils.mockRunContext(runContextFactory, execute, Map.of());

        AnsibleCLI.AnsibleOutput runOutput = execute.run(runContext);

        // ignore_errors keeps the run green so the structured output can be inspected
        assertThat(runOutput.getExitCode(), is(0));

        AnsibleCLI.AnsibleOutput.TaskOutput failedTask = runOutput.getPlaybooks().getFirst()
            .getPlays().getFirst().getTasks().getFirst();
        Map<String, Object> failedResult = (Map<String, Object>) failedTask.getHosts().getFirst().getResult();

        // the error reason is preserved for debugging, the rest of the payload is redacted
        assertThat(failedTask.getHosts().getFirst().getStatus(), is("ignored"));
        assertThat(failedResult.keySet(), containsInAnyOrder("changed", "msg"));
        assertThat(failedResult.containsKey("cmd"), is(false));
        assertThat(failedResult.containsKey("stdout"), is(false));
    }

    // kestra_logger.py falls back to a "::{...}::" stdout frame when it cannot write the outputs
    // file (see createContainerWritableFile); in EXPLICIT mode that frame is the only carrier of
    // the declared outputs map and must not be dropped by the merge loop in run(). The callback
    // tags its own frame with "_kestra_outputs_fallback": true so it can be told apart from a
    // user-authored "::{...}::" line on stdout with the same "outputs" key.
    @Test
    @SuppressWarnings("unchecked")
    void run_explicitMode_markedStdoutFallbackFrame_recoversDeclaredOutputs() throws Exception {
        AnsibleCLI execute = AnsibleCLI.builder()
            .id(IdUtils.create())
            .type(AnsibleCLI.class.getName())
            .docker(
                DockerOptions.builder()
                    .image("cytopia/ansible:latest-tools")
                    .entryPoint(Collections.emptyList())
                    .build()
            )
            .outputsMode(Property.ofValue(AnsibleCLI.OutputsMode.EXPLICIT))
            .commands(
                Property.ofValue(
                    List.of(
                        "echo '::{\"outputs\": {\"outputs\": {\"foo\": \"bar\"}, \"playbooks\": [], "
                            + "\"_kestra_outputs_fallback\": true}}::'"
                    )
                )
            )
            .build();

        RunContext runContext = TestsUtils.mockRunContext(runContextFactory, execute, Map.of());

        AnsibleCLI.AnsibleOutput runOutput = execute.run(runContext);

        assertThat(runOutput.getExitCode(), is(0));

        Object outputs = runOutput.getVars().get("outputs");
        assertThat(outputs, is(instanceOf(Map.class)));
        assertThat(((Map<String, Object>) outputs).get("foo"), is("bar"));
        // the marker is internal wiring between the callback and AnsibleCLI, never a task output
        assertThat(runOutput.getVars().containsKey("_kestra_outputs_fallback"), is(false));
    }

    // same frame shape as above but without the marker: a user-authored "::{...}::" line can
    // carry an "outputs" key too, and must stay skipped in EXPLICIT mode exactly as it did before
    // the fallback-recovery merge was introduced, otherwise raw playbook data could override a
    // value declared through the bundled kestra module.
    @Test
    @SuppressWarnings("unchecked")
    void run_explicitMode_unmarkedStdoutFrameWithOutputsKey_doesNotContributeOutputs() throws Exception {
        AnsibleCLI execute = AnsibleCLI.builder()
            .id(IdUtils.create())
            .type(AnsibleCLI.class.getName())
            .docker(
                DockerOptions.builder()
                    .image("cytopia/ansible:latest-tools")
                    .entryPoint(Collections.emptyList())
                    .build()
            )
            .outputsMode(Property.ofValue(AnsibleCLI.OutputsMode.EXPLICIT))
            .commands(
                Property.ofValue(
                    List.of(
                        "echo '::{\"outputs\": {\"outputs\": {\"foo\": \"bar\"}, \"playbooks\": []}}::'"
                    )
                )
            )
            .build();

        RunContext runContext = TestsUtils.mockRunContext(runContextFactory, execute, Map.of());

        AnsibleCLI.AnsibleOutput runOutput = execute.run(runContext);

        assertThat(runOutput.getExitCode(), is(0));

        Object outputs = runOutput.getVars().get("outputs");
        assertThat(outputs, is(instanceOf(Map.class)));
        assertThat(((Map<String, Object>) outputs).isEmpty(), is(true));
    }

    // same marked frame in ALL mode: the callback declares outputs in both modes, so its fallback
    // frame recovers them here too.
    @Test
    @SuppressWarnings("unchecked")
    void run_allMode_markedStdoutFrameWithOutputsKey_recoversDeclaredOutputs() throws Exception {
        AnsibleCLI execute = AnsibleCLI.builder()
            .id(IdUtils.create())
            .type(AnsibleCLI.class.getName())
            .docker(
                DockerOptions.builder()
                    .image("cytopia/ansible:latest-tools")
                    .entryPoint(Collections.emptyList())
                    .build()
            )
            .commands(
                Property.ofValue(
                    List.of(
                        "echo '::{\"outputs\": {\"outputs\": {\"foo\": \"bar\"}, \"playbooks\": [], "
                            + "\"_kestra_outputs_fallback\": true}}::'"
                    )
                )
            )
            .build();

        RunContext runContext = TestsUtils.mockRunContext(runContextFactory, execute, Map.of());

        AnsibleCLI.AnsibleOutput runOutput = execute.run(runContext);

        assertThat(runOutput.getExitCode(), is(0));

        Object outputs = runOutput.getVars().get("outputs");
        assertThat(outputs, is(instanceOf(Map.class)));
        assertThat(((Map<String, Object>) outputs).get("foo"), is("bar"));
        assertThat(runOutput.getVars().containsKey("_kestra_outputs_fallback"), is(false));
    }

    @Test
    @SuppressWarnings("unchecked")
    void run_allMode_unmarkedStdoutFrameWithOutputsKey_doesNotLeakIntoOutputs() throws Exception {
        AnsibleCLI execute = AnsibleCLI.builder()
            .id(IdUtils.create())
            .type(AnsibleCLI.class.getName())
            .docker(
                DockerOptions.builder()
                    .image("cytopia/ansible:latest-tools")
                    .entryPoint(Collections.emptyList())
                    .build()
            )
            .commands(
                Property.ofValue(
                    List.of(
                        "echo '::{\"outputs\": {\"outputs\": {\"foo\": \"bar\"}, \"playbooks\": []}}::'"
                    )
                )
            )
            .build();

        RunContext runContext = TestsUtils.mockRunContext(runContextFactory, execute, Map.of());

        AnsibleCLI.AnsibleOutput runOutput = execute.run(runContext);

        assertThat(runOutput.getExitCode(), is(0));

        // an unmarked frame is indistinguishable from user output: its nested "outputs" must not leak through
        Object outputs = runOutput.getVars().get("outputs");
        assertThat(outputs, is(instanceOf(Map.class)));
        assertThat(((Map<?, ?>) outputs).isEmpty(), is(true));
    }

    @Test
    @SuppressWarnings("unchecked")
    void run_withStructuredOutputs() throws Exception {
        AnsibleCLI execute = AnsibleCLI.builder()
            .id(IdUtils.create())
            .type(AnsibleCLI.class.getName())
            .docker(
                DockerOptions.builder()
                    .image("cytopia/ansible:latest-tools")
                    .entryPoint(Collections.emptyList())
                    .build()
            )
            .inputFiles(
                Map.of(
                    "playbooks/playbook.yml", storage.put(
                        TenantService.MAIN_TENANT,
                        null,
                        URI.create("/" + IdUtils.create() + ".ion"),
                        this.getClass().getClassLoader().getResourceAsStream("playbooks/playbook.yml")
                    ).toString()
                )
            )
            .commands(
                Property.ofValue(
                    List.of(
                        "ansible-playbook -i localhost -c local playbooks/playbook.yml"
                    )
                )
            )
            .resultsStorage(Property.ofValue(AnsibleCLI.ResultsStorage.INLINE))
            .build();

        RunContext runContext = TestsUtils.mockRunContext(runContextFactory, execute, Map.of());

        AnsibleCLI.AnsibleOutput runOutput = execute.run(runContext);

        assertThat(runOutput.getExitCode(), is(0));

        List<AnsibleCLI.AnsibleOutput.PlaybookOutput> playbooks = runOutput.getPlaybooks();
        assertThat(playbooks, is(notNullValue()));
        assertThat(playbooks.size(), is(1));

        AnsibleCLI.AnsibleOutput.PlaybookOutput pb0 = playbooks.getFirst();
        assertThat(pb0.getPlays(), is(notNullValue()));
        assertThat(pb0.getPlays().size(), is(1));

        AnsibleCLI.AnsibleOutput.PlayOutput play0 = pb0.getPlays().getFirst();
        // no explicit name in playbook.yml => ansible uses hosts pattern as play name
        assertThat(
            play0.getName(), anyOf(
                is("localhost"),
                is("unnamed_play"),
                is("implicit_play")
            )
        );

        assertThat(play0.getTasks(), is(notNullValue()));
        assertThat(play0.getTasks().size(), is(6));

        List<AnsibleCLI.AnsibleOutput.TaskOutput> tasks = play0.getTasks();
        assertThat(tasks.get(0).getName(), is("Print items"));
        assertThat(tasks.get(1).getName(), is("Create file"));
        assertThat(tasks.get(2).getName(), is("Register output file to var"));
        assertThat(tasks.get(3).getName(), is("Print return information from the previous task"));
        assertThat(tasks.get(4).getName(), is("Prints two lines of messages"));
        assertThat(tasks.get(5).getName(), is("Prints two other lines of messages"));

        for (AnsibleCLI.AnsibleOutput.TaskOutput t : tasks) {
            assertThat(t.getHosts(), is(notNullValue()));
            assertThat(t.getHosts().size(), is(1));
            assertThat(t.getHosts().getFirst().getHost(), is("localhost"));
            assertThat(t.getHosts().getFirst().getStatus(), is("ok"));
            assertThat(t.getHosts().getFirst().getResult(), is(instanceOf(Map.class)));
        }

        // Task 1: loop -> results msgs
        Map<String, Object> t1res = (Map<String, Object>) tasks.get(0).getHosts().getFirst().getResult();
        List<Map<String, Object>> results = (List<Map<String, Object>>) t1res.get("results");
        List<String> resultMessage = results.stream()
            .map(m -> (String) m.get("msg"))
            .toList();
        assertThat(resultMessage.size(), is(2));
        assertThat(resultMessage, containsInAnyOrder("another_variable", "a_variable"));

        // Task 4: debug var myOutput -> myOutput.stdout
        Map<String, Object> t4res = (Map<String, Object>) tasks.get(3).getHosts().getFirst().getResult();
        String resultFromVar = (String) ((Map<String, Object>) t4res.get("myOutput")).get("stdout");
        assertThat(resultFromVar, is("Test output"));

        // Task 5: debug msg list
        Map<String, Object> t5res = (Map<String, Object>) tasks.get(4).getHosts().getFirst().getResult();
        List<String> messages = (List<String>) t5res.get("msg");
        assertThat(messages.size(), is(2));
        assertThat(messages, containsInAnyOrder("Multiline message : line 1", "Multiline message : line 2"));

        // Task 6: debug msg list
        Map<String, Object> t6res = (Map<String, Object>) tasks.get(5).getHosts().getFirst().getResult();
        List<String> additionalMessages = (List<String>) t6res.get("msg");
        assertThat(additionalMessages.size(), is(2));
        assertThat(additionalMessages, containsInAnyOrder("Multiline message : line 3", "Multiline message : line 4"));
    }

    @Test
    void run_emitsLogsUnderDynamicTaskRuns() throws Exception {
        AnsibleCLI execute = AnsibleCLI.builder()
            .id(IdUtils.create())
            .type(AnsibleCLI.class.getName())
            .docker(
                DockerOptions.builder()
                    .image("cytopia/ansible:latest-tools")
                    .entryPoint(Collections.emptyList())
                    .build()
            )
            .inputFiles(
                Map.of(
                    "playbooks/playbook.yml", storage.put(
                        TenantService.MAIN_TENANT,
                        null,
                        URI.create("/" + IdUtils.create() + ".ion"),
                        this.getClass().getClassLoader().getResourceAsStream("playbooks/playbook.yml")
                    ).toString()
                )
            )
            .commands(
                Property.ofValue(
                    List.of("ansible-playbook -i localhost -c local playbooks/playbook.yml")
                )
            )
            .build();

        RunContext runContext = TestsUtils.mockRunContext(runContextFactory, execute, Map.of());

        List<LogEntry> logs = new CopyOnWriteArrayList<>();
        Flux<LogEntry> receive = TestsUtils.receive(logQueue, l -> logs.add(l.getLeft()));

        AnsibleCLI.AnsibleOutput runOutput = execute.run(runContext);
        assertThat(runOutput.getExitCode(), is(0));

        // Each Ansible task produces a dynamic taskrun (issue kestra-ee#8520): its host results
        // must be emitted as logs tagged with the dynamic taskrun id, not the parent root.
        Set<String> dynamicTaskRunIds = runContext.dynamicWorkerResults().stream()
            .map(r -> r.getTaskRun().getId())
            .collect(Collectors.toSet());
        assertThat(dynamicTaskRunIds, is(not(empty())));

        LogAwait.awaitLog(logs, l -> l.getTaskRunId() != null && dynamicTaskRunIds.contains(l.getTaskRunId()));
        receive.blockLast();

        List<LogEntry> dynamicLogs = List.copyOf(logs).stream()
            .filter(l -> l.getTaskRunId() != null && dynamicTaskRunIds.contains(l.getTaskRunId()))
            .toList();

        // logs are attributed to each task's dynamic taskrun, all on the single localhost host
        assertThat(dynamicLogs, is(not(empty())));
        assertThat(dynamicLogs.stream().allMatch(l -> l.getMessage() != null && l.getMessage().contains("[localhost]")), is(true));
        assertThat(dynamicLogs.stream().anyMatch(l -> l.getMessage().contains("[localhost] ok")), is(true));
        // attemptNumber MUST be 0: logs are grouped per taskrun by (taskRunId, attemptNumber) and a
        // single-attempt taskrun's logs live under attempt 0
        assertThat(dynamicLogs.stream().allMatch(l -> l.getAttemptNumber() != null && l.getAttemptNumber() == 0), is(true));
    }

    // issue #126 follow-up: the size guard must trip after dynamic taskrun logs are emitted, not
    // before, so a run that exceeds maxOutputsSize still leaves per-task diagnostics behind
    // instead of failing with zero information (the original "no error anywhere" complaint).
    @Test
    void run_sizeGuardTripped_stillEmitsDynamicTaskRunLogs() throws Exception {
        AnsibleCLI execute = AnsibleCLI.builder()
            .id(IdUtils.create())
            .type(AnsibleCLI.class.getName())
            .docker(
                DockerOptions.builder()
                    .image("cytopia/ansible:latest-tools")
                    .entryPoint(Collections.emptyList())
                    .build()
            )
            .inputFiles(
                Map.of(
                    "playbooks/playbook.yml", storage.put(
                        TenantService.MAIN_TENANT,
                        null,
                        URI.create("/" + IdUtils.create() + ".ion"),
                        this.getClass().getClassLoader().getResourceAsStream("playbooks/playbook.yml")
                    ).toString()
                )
            )
            .commands(
                Property.ofValue(
                    List.of(
                        "ansible-playbook -i localhost -c local playbooks/playbook.yml",
                        // A second command pads the merged payload past the bound via the stdout
                        // "::{...}::" path, so the playbook's own outputs file (~3 KB) still reads
                        // back normally and its per-host logs are emitted before the guard trips.
                        "echo \"::{\\\"outputs\\\":{\\\"playbooks\\\":[{\\\"plays\\\":[{\\\"name\\\":\\\"$(head -c 40000 /dev/zero | tr '\\0' x)\\\"}]}]}}::\""
                    )
                )
            )
            // above the playbook's outputs file, below the padded merged payload
            .maxOutputsSize(Property.ofValue(20_000L))
            .build();

        RunContext runContext = TestsUtils.mockRunContext(runContextFactory, execute, Map.of());

        IllegalStateException e = org.junit.jupiter.api.Assertions.assertThrows(
            IllegalStateException.class,
            () -> execute.run(runContext)
        );
        assertThat(e.getMessage(), containsString("maxOutputsSize"));

        assertThat(runContext.dynamicWorkerResults(), is(not(empty())));
    }

    private AnsibleCLI ignoreErrorsTask(String playbook) throws Exception {
        return AnsibleCLI.builder()
            .id(IdUtils.create())
            .type(AnsibleCLI.class.getName())
            .docker(
                DockerOptions.builder()
                    .image("cytopia/ansible:latest-tools")
                    .entryPoint(Collections.emptyList())
                    .build()
            )
            .inputFiles(
                Map.of(
                    "playbooks/" + playbook, storage.put(
                        TenantService.MAIN_TENANT,
                        null,
                        URI.create("/" + IdUtils.create() + ".ion"),
                        this.getClass().getClassLoader().getResourceAsStream("playbooks/" + playbook)
                    ).toString()
                )
            )
            .commands(Property.ofValue(List.of("ansible-playbook -i localhost -c local playbooks/" + playbook)))
            .build();
    }

    @Test
    @SuppressWarnings("unchecked")
    void run_ignoredUnreachable_reportsIgnoredAndKeepsTaskRunSuccess() throws Exception {
        var execute = ignoreErrorsTask("playbook-ignore-unreachable.yml");
        RunContext runContext = TestsUtils.mockRunContext(runContextFactory, execute, Map.of());

        var runOutput = execute.run(runContext);
        assertThat(runOutput.getExitCode(), is(0));

        var tasks = runOutput.getPlaybooks().getFirst().getPlays().getFirst().getTasks();
        assertThat(tasks.get(0).getHosts().getFirst().getStatus(), is("ignored"));
        assertThat(tasks.get(1).getHosts().getFirst().getStatus(), is("ok"));

        var states = runContext.dynamicWorkerResults().stream().map(r -> r.getTaskRun().getState().getCurrent()).toList();
        assertThat(states, is(not(empty())));
        assertThat(states.stream().allMatch(st -> st == State.Type.SUCCESS), is(true));
    }

    @Test
    @SuppressWarnings("unchecked")
    void run_ignoredFailure_keepsTaskRunSuccessAndLogsWarn() throws Exception {
        var execute = ignoreErrorsTask("playbook-ignore-errors.yml");
        RunContext runContext = TestsUtils.mockRunContext(runContextFactory, execute, Map.of());

        List<LogEntry> logs = new CopyOnWriteArrayList<>();
        Flux<LogEntry> receive = TestsUtils.receive(logQueue, l -> logs.add(l.getLeft()));

        var runOutput = execute.run(runContext);
        assertThat(runOutput.getExitCode(), is(0));

        var tasks = runOutput.getPlaybooks().getFirst().getPlays().getFirst().getTasks();
        assertThat(tasks.get(0).getHosts().getFirst().getStatus(), is("ignored"));
        assertThat(((Map<String, Object>) tasks.get(0).getHosts().getFirst().getResult()).get("failed"), is(true));
        assertThat(tasks.get(1).getHosts().getFirst().getStatus(), is("ok"));

        var states = runContext.dynamicWorkerResults().stream().map(r -> r.getTaskRun().getState().getCurrent()).toList();
        assertThat(states, is(not(empty())));
        assertThat(states.stream().allMatch(st -> st == State.Type.SUCCESS), is(true));

        var warn = LogAwait.awaitLog(logs, l -> l.getMessage() != null && l.getMessage().startsWith("[localhost] ignored"));
        receive.blockLast();
        assertThat(warn.getLevel(), is(Level.WARN));
        assertThat(warn.getMessage(), containsString("non-zero return code"));
    }

    @Test
    void run_ignoredAndRealFailure_onlyRealFailureTaskRunFails() throws Exception {
        var execute = ignoreErrorsTask("playbook-ignore-errors-mixed.yml");
        RunContext runContext = TestsUtils.mockRunContext(runContextFactory, execute, Map.of());

        assertThrows(RunnableTaskException.class, () -> execute.run(runContext));

        var states = runContext.dynamicWorkerResults().stream().map(r -> r.getTaskRun().getState().getCurrent()).toList();
        assertThat(states.stream().filter(st -> st == State.Type.FAILED).count(), is(1L));
        assertThat(states.stream().filter(st -> st == State.Type.SUCCESS).count(), is(1L));
    }

    @Test
    @SuppressWarnings("unchecked")
    void run_rescuedFailure_keepsTaskRunSuccessAndLogsWarn() throws Exception {
        var execute = ignoreErrorsTask("playbook-rescued.yml");
        RunContext runContext = TestsUtils.mockRunContext(runContextFactory, execute, Map.of());

        List<LogEntry> logs = new CopyOnWriteArrayList<>();
        Flux<LogEntry> receive = TestsUtils.receive(logQueue, l -> logs.add(l.getLeft()));

        var runOutput = execute.run(runContext);
        assertThat(runOutput.getExitCode(), is(0));

        var tasks = runOutput.getPlaybooks().getFirst().getPlays().getFirst().getTasks();
        assertThat(tasks.get(0).getHosts().getFirst().getStatus(), is("ignored"));
        assertThat(((Map<String, Object>) tasks.get(0).getHosts().getFirst().getResult()).get("failed"), is(true));
        assertThat(tasks.get(1).getHosts().getFirst().getStatus(), is("ok"));

        var states = runContext.dynamicWorkerResults().stream().map(r -> r.getTaskRun().getState().getCurrent()).toList();
        assertThat(states, is(not(empty())));
        assertThat(states.stream().allMatch(st -> st == State.Type.SUCCESS), is(true));

        var warn = LogAwait.awaitLog(logs, l -> l.getMessage() != null && l.getMessage().startsWith("[localhost] ignored"));
        receive.blockLast();
        assertThat(warn.getLevel(), is(Level.WARN));
    }

    @Test
    void run_failureInsideRescue_stillFails() throws Exception {
        var execute = ignoreErrorsTask("playbook-rescue-fails.yml");
        RunContext runContext = TestsUtils.mockRunContext(runContextFactory, execute, Map.of());

        assertThrows(RunnableTaskException.class, () -> execute.run(runContext));

        var states = runContext.dynamicWorkerResults().stream().map(r -> r.getTaskRun().getState().getCurrent()).toList();
        assertThat(states.stream().filter(st -> st == State.Type.FAILED).count(), is(1L));
        assertThat(states.stream().filter(st -> st == State.Type.SUCCESS).count(), is(1L));
    }

    @Test
    void run_rescuedAndBlockWithoutRescue_onlyRealFailureTaskRunFails() throws Exception {
        var execute = ignoreErrorsTask("playbook-rescue-mixed.yml");
        RunContext runContext = TestsUtils.mockRunContext(runContextFactory, execute, Map.of());

        assertThrows(RunnableTaskException.class, () -> execute.run(runContext));

        var states = runContext.dynamicWorkerResults().stream().map(r -> r.getTaskRun().getState().getCurrent()).toList();
        assertThat(states.stream().filter(st -> st == State.Type.FAILED).count(), is(1L));
        assertThat(states.stream().filter(st -> st == State.Type.SUCCESS).count(), is(2L));
    }

    @Test
    @SuppressWarnings("unchecked")
    void run_withStructuredOutputs_multipleHosts() throws Exception {
        // inventory with 2 hosts
        String inventory = """
            [local_servers]
            localhost1 ansible_connection=local
            localhost2 ansible_connection=local
            """;

        // playbook from test resources
        URI inventoryUri = storage.put(
            TenantService.MAIN_TENANT,
            null,
            URI.create("/" + IdUtils.create() + ".ion"),
            new java.io.ByteArrayInputStream(inventory.getBytes(java.nio.charset.StandardCharsets.UTF_8))
        );

        URI playbookUri = storage.put(
            TenantService.MAIN_TENANT,
            null,
            URI.create("/" + IdUtils.create() + ".ion"),
            this.getClass().getClassLoader().getResourceAsStream("playbooks/playbook_with_multiple_hosts.yml")
        );

        AnsibleCLI execute = AnsibleCLI.builder()
            .id(IdUtils.create())
            .type(AnsibleCLI.class.getName())
            .docker(
                DockerOptions.builder()
                    .image("cytopia/ansible:latest-tools")
                    .entryPoint(Collections.emptyList())
                    .build()
            )
            .inputFiles(
                Map.of(
                    "inventory.ini", inventoryUri.toString(),
                    "playbook.yml", playbookUri.toString()
                )
            )
            .commands(
                Property.ofValue(
                    List.of(
                        "ansible-playbook -i inventory.ini -c local playbook.yml"
                    )
                )
            )
            .build();

        RunContext runContext = TestsUtils.mockRunContext(runContextFactory, execute, Map.of());

        AnsibleCLI.AnsibleOutput runOutput = execute.run(runContext);

        assertThat(runOutput.getExitCode(), is(0));

        List<AnsibleCLI.AnsibleOutput.PlaybookOutput> playbooks = runOutput.getPlaybooks();
        assertThat(playbooks, is(notNullValue()));
        assertThat(playbooks.size(), is(1));

        AnsibleCLI.AnsibleOutput.PlaybookOutput pb0 = playbooks.getFirst();
        assertThat(pb0.getPlays(), is(notNullValue()));
        assertThat(pb0.getPlays().size(), is(1));

        AnsibleCLI.AnsibleOutput.PlayOutput play0 = pb0.getPlays().getFirst();
        assertThat(play0.getName(), is("Hello World Playbook"));

        assertThat(play0.getTasks(), is(notNullValue()));
        assertThat(play0.getTasks().size(), is(2));

        List<AnsibleCLI.AnsibleOutput.TaskOutput> tasks = play0.getTasks();
        assertThat(tasks.get(0).getName(), is("Task 1"));
        assertThat(tasks.get(1).getName(), is("Task 2"));

        // Each task should have 2 host results
        for (AnsibleCLI.AnsibleOutput.TaskOutput t : tasks) {
            assertThat(t.getHosts(), is(notNullValue()));
            assertThat(t.getHosts().size(), is(2));

            List<String> hosts = t.getHosts().stream()
                .map(AnsibleCLI.AnsibleOutput.HostResult::getHost)
                .toList();
            assertThat(hosts, containsInAnyOrder("localhost1", "localhost2"));

            for (AnsibleCLI.AnsibleOutput.HostResult hr : t.getHosts()) {
                assertThat(hr.getStatus(), is("ok"));
                assertThat(hr.getResult(), is(instanceOf(Map.class)));
            }
        }

        // Task 1 message per host
        Map<String, Object> t1h0 = (Map<String, Object>) tasks.get(0).getHosts().get(0).getResult();
        Map<String, Object> t1h1 = (Map<String, Object>) tasks.get(0).getHosts().get(1).getResult();
        assertThat(
            List.of(t1h0.get("msg"), t1h1.get("msg")),
            everyItem(is("Hello from task 1"))
        );

        // Task 2 message per host
        Map<String, Object> t2h0 = (Map<String, Object>) tasks.get(1).getHosts().get(0).getResult();
        Map<String, Object> t2h1 = (Map<String, Object>) tasks.get(1).getHosts().get(1).getResult();
        assertThat(
            List.of(t2h0.get("msg"), t2h1.get("msg")),
            everyItem(is("Hello from task 2"))
        );
    }

    @Test
    @SuppressWarnings("unchecked")
    void run_withStructuredOutputs_multipleCommands_mergesPlaybooksAndLogs() throws Exception {
        // inventory for the multi-host playbook
        String inventory = """
            [local_servers]
            localhost1 ansible_connection=local
            localhost2 ansible_connection=local
            """;

        URI inventoryUri = storage.put(
            TenantService.MAIN_TENANT,
            null,
            URI.create("/" + IdUtils.create() + ".ion"),
            new java.io.ByteArrayInputStream(inventory.getBytes(java.nio.charset.StandardCharsets.UTF_8))
        );

        // reuse existing playbooks already used by other tests
        URI pb1Uri = storage.put(
            TenantService.MAIN_TENANT,
            null,
            URI.create("/" + IdUtils.create() + ".ion"),
            this.getClass().getClassLoader().getResourceAsStream("playbooks/playbook.yml")
        );

        URI pb2Uri = storage.put(
            TenantService.MAIN_TENANT,
            null,
            URI.create("/" + IdUtils.create() + ".ion"),
            this.getClass().getClassLoader().getResourceAsStream("playbooks/playbook_with_multiple_hosts.yml")
        );

        AnsibleCLI execute = AnsibleCLI.builder()
            .id(IdUtils.create())
            .type(AnsibleCLI.class.getName())
            .docker(
                DockerOptions.builder()
                    .image("cytopia/ansible:latest-tools")
                    .entryPoint(Collections.emptyList())
                    .build()
            )
            .inputFiles(
                Map.of(
                    // first playbook (single host)
                    "playbooks/playbook.yml", pb1Uri.toString(),
                    // second playbook (multi-host)
                    "playbooks/playbook_with_multiple_hosts.yml", pb2Uri.toString(),
                    // inventory for second playbook
                    "inventory.ini", inventoryUri.toString()
                )
            )
            // Two distinct ansible-playbook commands => triggers multi-command behavior
            .commands(
                Property.ofValue(
                    List.of(
                        "ansible-playbook -i localhost -c local playbooks/playbook.yml",
                        "ansible-playbook -i inventory.ini -c local playbooks/playbook_with_multiple_hosts.yml"
                    )
                )
            )
            .outputLogFile(Property.ofValue(true))
            .build();

        RunContext runContext = TestsUtils.mockRunContext(runContextFactory, execute, Map.of());

        AnsibleCLI.AnsibleOutput runOutput = execute.run(runContext);

        assertThat(runOutput.getExitCode(), is(0));

        // per-host results are stored once, in the typed playbooks
        assertThat(runOutput.getVars().containsKey("playbooks"), is(false));

        // playbook.yml => 6 tasks * 1 host = 6 results
        // playbook_with_multiple_hosts.yml => 2 tasks * 2 hosts = 4 results
        // total = 10
        assertThat(hostResults(runOutput).size(), is(10));

        // ---------------------------
        // Verify merged structured playbooks
        // ---------------------------
        List<AnsibleCLI.AnsibleOutput.PlaybookOutput> playbooks = runOutput.getPlaybooks();
        assertThat(playbooks, is(notNullValue()));
        assertThat(playbooks.size(), is(2));

        // Playbook 1 (playbooks/playbook.yml)
        AnsibleCLI.AnsibleOutput.PlaybookOutput pb0 = playbooks.get(0);
        assertThat(pb0.getPlays(), is(notNullValue()));
        assertThat(pb0.getPlays().size(), is(1));
        assertThat(pb0.getPlays().getFirst().getTasks().size(), is(6));

        // Playbook 2 (playbooks/playbook_with_multiple_hosts.yml)
        AnsibleCLI.AnsibleOutput.PlaybookOutput pb1 = playbooks.get(1);
        assertThat(pb1.getPlays(), is(notNullValue()));
        assertThat(pb1.getPlays().size(), is(1));
        assertThat(pb1.getPlays().getFirst().getName(), is("Hello World Playbook"));
        assertThat(pb1.getPlays().getFirst().getTasks().size(), is(2));

        // Verify log file content contains traces of BOTH playbooks
        URI logUri = runOutput.getOutputFiles().get("log");
        assertThat(logUri, is(notNullValue()));

        String logContent;
        try (java.io.InputStream is = storage.get(TenantService.MAIN_TENANT, null, logUri)) {
            logContent = new String(is.readAllBytes(), java.nio.charset.StandardCharsets.UTF_8);
        }

        // From playbook.yml we expect to see task "Print items"
        assertThat(logContent, containsString("\"task\":\"Print items\""));

        // From playbook_with_multiple_hosts.yml we expect to see play "Hello World Playbook"
        assertThat(logContent, containsString("\"play\":\"Hello World Playbook\""));
    }

    @Test
    void run_withAutoAssets_inventory() throws Exception {
        assetManagerFactory.reset();

        var inventory = """
            [webservers]
            web1.example.com
            web2.example.com

            [databases]
            db1.example.com
            """;

        var inventoryUri = storage.put(
            TenantService.MAIN_TENANT,
            null,
            URI.create("/" + IdUtils.create() + ".ion"),
            new java.io.ByteArrayInputStream(inventory.getBytes(java.nio.charset.StandardCharsets.UTF_8))
        );

        var execute = AnsibleCLI.builder()
            .id(IdUtils.create())
            .type(AnsibleCLI.class.getName())
            .docker(
                DockerOptions.builder()
                    .image("cytopia/ansible:latest-tools")
                    .entryPoint(Collections.emptyList())
                    .build()
            )
            .assets(new AssetsDeclaration(true, null, null))
            .inputFiles(
                Map.of(
                    "inventory.ini", inventoryUri.toString()
                )
            )
            .commands(Property.ofValue(List.of("echo noop")))
            .build();

        var runContext = TestsUtils.mockRunContext(runContextFactory, execute, Map.of());

        execute.run(runContext);

        var emitted = assetManagerFactory.emitter().emitted();
        assertThat(emitted.size(), is(1));

        var firstEmit = emitted.getFirst();
        assertThat(firstEmit.outputs(), empty());
        assertThat(firstEmit.inputs().size(), is(3));

        var inputIds = firstEmit.inputs().stream()
            .map(AssetIdentifier::id)
            .toList();
        assertThat(
            inputIds, containsInAnyOrder(
                "web1.example.com",
                "web2.example.com",
                "db1.example.com"
            )
        );

        for (var input : firstEmit.inputs()) {
            assertThat(input.type(), is("io.kestra.plugin.ee.assets.VM"));
        }
    }

    @Test
    void run_withAutoAssets_inventory_shouldNotReEmitExistingHosts() throws Exception {
        assetManagerFactory.reset();

        var firstInventory = """
            [webservers]
            web1.example.com ansible_user=ubuntu
            web2.example.com

            [webservers:vars]
            ansible_port=22

            [ungrouped]
            standalone-host
            web1.example.com # duplicate should be deduped
            invalid:host
            """;

        var secondInventory = """
            [webservers]
            web1.example.com
            web2.example.com

            [ungrouped]
            standalone-host
            """;

        var firstInventoryUri = storage.put(
            TenantService.MAIN_TENANT,
            null,
            URI.create("/" + IdUtils.create() + ".ion"),
            new java.io.ByteArrayInputStream(firstInventory.getBytes(java.nio.charset.StandardCharsets.UTF_8))
        );
        var secondInventoryUri = storage.put(
            TenantService.MAIN_TENANT,
            null,
            URI.create("/" + IdUtils.create() + ".ion"),
            new java.io.ByteArrayInputStream(secondInventory.getBytes(java.nio.charset.StandardCharsets.UTF_8))
        );

        var firstTask = AnsibleCLI.builder()
            .id(IdUtils.create())
            .type(AnsibleCLI.class.getName())
            .docker(
                DockerOptions.builder()
                    .image("cytopia/ansible:latest-tools")
                    .entryPoint(Collections.emptyList())
                    .build()
            )
            .assets(new AssetsDeclaration(true, null, null))
            .inputFiles(
                Map.of(
                    "inventory.ini", firstInventoryUri.toString()
                )
            )
            .commands(Property.ofValue(List.of("echo first run")))
            .build();

        var secondTask = AnsibleCLI.builder()
            .id(IdUtils.create())
            .type(AnsibleCLI.class.getName())
            .docker(
                DockerOptions.builder()
                    .image("cytopia/ansible:latest-tools")
                    .entryPoint(Collections.emptyList())
                    .build()
            )
            .assets(new AssetsDeclaration(true, null, null))
            .inputFiles(
                Map.of(
                    "inventory.ini", secondInventoryUri.toString()
                )
            )
            .commands(Property.ofValue(List.of("echo second run")))
            .build();

        firstTask.run(TestsUtils.mockRunContext(runContextFactory, firstTask, Map.of()));
        secondTask.run(TestsUtils.mockRunContext(runContextFactory, secondTask, Map.of()));

        var emitted = assetManagerFactory.emitter().emitted();
        assertThat(emitted.size(), is(1));
        assertThat(emitted.getFirst().inputs().size(), is(3));
    }

    @Test
    void run_withRequirementsTxt_autoInstalls() throws Exception {
        AnsibleCLI execute = AnsibleCLI.builder()
            .id(IdUtils.create())
            .type(AnsibleCLI.class.getName())
            .docker(
                DockerOptions.builder()
                    .image("cytopia/ansible:latest-tools")
                    .entryPoint(Collections.emptyList())
                    .build()
            )
            .inputFiles(
                Map.of(
                    "requirements.txt", "proxmoxer==2.0.1\n"
                )
            )
            .commands(
                Property.ofValue(
                    List.of(
                        // Will fail if proxmoxer was not pip-installed beforehand.
                        "python -c \"import proxmoxer; print('proxmoxer imported')\""
                    )
                )
            )
            .build();

        RunContext runContext = TestsUtils.mockRunContext(runContextFactory, execute, Map.of());

        ScriptOutput runOutput = execute.run(runContext);

        assertThat(runOutput.getExitCode(), is(0));
    }

    @Test
    @EnabledIf(value = "isGalaxyAvailable", disabledReason = "Ansible Galaxy is unavailable")
    void run_withRequirementsYml_autoInstalls() throws Exception {
        // Use a Galaxy role rather than a collection: roles are never bundled with Ansible,
        // so a successful `ansible-galaxy role list` for it proves the auto-install ran.
        AnsibleCLI execute = AnsibleCLI.builder()
            .id(IdUtils.create())
            .type(AnsibleCLI.class.getName())
            .docker(
                DockerOptions.builder()
                    .image("cytopia/ansible:latest-tools")
                    .entryPoint(Collections.emptyList())
                    .build()
            )
            .inputFiles(
                Map.of(
                    "requirements.yml", """
                        ---
                        roles:
                          - name: geerlingguy.docker
                        """
                )
            )
            .commands(
                Property.ofValue(
                    List.of(
                        // Will fail (non-zero exit) if the role was not installed.
                        "ansible-galaxy role list geerlingguy.docker"
                    )
                )
            )
            .build();

        RunContext runContext = TestsUtils.mockRunContext(runContextFactory, execute, Map.of());

        ScriptOutput runOutput = execute.run(runContext);

        assertThat(runOutput.getExitCode(), is(0));
    }

    @Test
    void run_autoInstallGalaxyDisabled_skipsRoleInstall() throws Exception {
        AnsibleCLI execute = AnsibleCLI.builder()
            .id(IdUtils.create())
            .type(AnsibleCLI.class.getName())
            .docker(
                DockerOptions.builder()
                    .image("cytopia/ansible:latest-tools")
                    .entryPoint(Collections.emptyList())
                    .build()
            )
            .autoInstallGalaxyRequirements(Property.ofValue(false))
            .inputFiles(
                Map.of(
                    "requirements.yml", """
                        ---
                        roles:
                          - name: geerlingguy.docker
                        """
                )
            )
            .commands(
                Property.ofValue(
                    List.of(
                        // With auto-install disabled, the role must not be present.
                        // `ansible-galaxy role list <role>` only warns (exit 0) when a role
                        // is missing, so grep the listing to force a non-zero exit on absence.
                        "ansible-galaxy role list 2>/dev/null | grep -q geerlingguy.docker"
                    )
                )
            )
            .build();

        RunContext runContext = TestsUtils.mockRunContext(runContextFactory, execute, Map.of());

        try {
            ScriptOutput runOutput = execute.run(runContext);
            // Some task runners surface failures via non-zero exitCode rather than throwing.
            // AssertionError is an Error (not Exception), so a passing 0 still fails the test.
            assertThat(runOutput.getExitCode(), is(not(0)));
        } catch (Exception e) {
            // Expected: command failed because the role is missing.
        }
    }

    @Test
    void run_autoInstallDisabled_skipsPipInstall() throws Exception {
        AnsibleCLI execute = AnsibleCLI.builder()
            .id(IdUtils.create())
            .type(AnsibleCLI.class.getName())
            .docker(
                DockerOptions.builder()
                    .image("cytopia/ansible:latest-tools")
                    .entryPoint(Collections.emptyList())
                    .build()
            )
            .autoInstallPythonRequirements(Property.ofValue(false))
            .inputFiles(
                Map.of(
                    "requirements.txt", "proxmoxer==2.0.1\n"
                )
            )
            .commands(
                Property.ofValue(
                    List.of(
                        // With auto-install disabled, proxmoxer is not installed and import must fail.
                        "python -c \"import proxmoxer\""
                    )
                )
            )
            .build();

        RunContext runContext = TestsUtils.mockRunContext(runContextFactory, execute, Map.of());

        try {
            ScriptOutput runOutput = execute.run(runContext);
            // Some task runners surface failures via non-zero exitCode rather than throwing.
            // AssertionError is an Error (not Exception), so a passing 0 still fails the test.
            assertThat(runOutput.getExitCode(), is(not(0)));
        } catch (Exception e) {
            // Expected: command failed because proxmoxer is missing.
        }
    }

    @Test
    void shouldReproduceVaultSerializationBug() throws Exception {

        AnsibleCLI task = AnsibleCLI.builder()
            .id(IdUtils.create())
            .type(AnsibleCLI.class.getName())
            .beforeCommands(
                Property.ofValue(
                    List.of(
                        "pip install --default-timeout=60 \"ansible>=9,<10\""
                    )
                )
            )
            .inputFiles(
                Map.of(

                    "inventory.ini",
                    """
                        [target]
                        localhost ansible_connection=local
                        """,

                    "vault_vars.yml",
                    """
                        vault_secret_value: !vault |
                          $ANSIBLE_VAULT;1.1;AES256
                          35363665656162366638396161616466313965383938313366633734306266633433333265313862
                          3633646532336664623966666663386531363262336638360a363033373931376432393761613163
                          35346336383665626335346134613638663561373230616631623538313636306332383431363637
                          6665623938653066390a396563323430326335303164626661623064313234333633313431613666
                          65666131633031653630393066383663373630666532383164303837663735393030
                        """,

                    "playbook.yml",
                    """
                        ---
                        - name: Reproduce vault serialization bug
                          hosts: target
                          gather_facts: false
                          tasks:
                            - name: Hello world
                              ansible.builtin.debug:
                                msg: Hello!!

                            - name: Load vault-encrypted vars at runtime
                              ansible.builtin.include_vars:
                                file: vault_vars.yml

                            - name: Use vault-encrypted variable in a task
                              ansible.builtin.debug:
                                msg: "Vault value is {{ '{{' }} vault_secret_value {{ '}}' }}"

                            - name: Set fact from vault-encrypted variable
                              ansible.builtin.set_fact:
                                derived_value: "{{ '{{' }} vault_secret_value {{ '}}' }}"

                            - name: Use derived vault fact
                              ansible.builtin.debug:
                                msg: "Derived value is {{ '{{' }} derived_value {{ '}}' }}"
                        """
                )
            )
            .commands(
                Property.ofValue(
                    List.of(
                        "echo \"bugreport\" > /tmp/vault_pass.txt && ansible-playbook -i inventory.ini --vault-password-file /tmp/vault_pass.txt playbook.yml"
                    )
                )
            )

            .taskRunner(
                io.kestra.plugin.scripts.runner.docker.Docker.builder()
                    .type(io.kestra.plugin.scripts.runner.docker.Docker.class.getName())
                    .image("python:3.12-trixie")
                    .pullPolicy(Property.ofValue(PullPolicy.IF_NOT_PRESENT))
                    .build()
            )
            .build();

        RunContext runContext = TestsUtils.mockRunContext(runContextFactory, task, Map.of());
        AnsibleCLI.AnsibleOutput output = task.run(runContext);

        assertThat(output.getExitCode(), is(0));
        assertThat(output.getPlaybooks(), is(notNullValue()));
        assertThat(output.getPlaybooks().getFirst().getPlays(), is(notNullValue()));

    }

    // issue #120: subdirectory playbook + image-set ANSIBLE_CALLBACK_PLUGINS must still capture outputs.
    @Test
    @SuppressWarnings("unchecked")
    void run_capturesOutputs_whenPlaybookInSubdir_andImageOverridesCallbackPath_issue120() throws Exception {
        AnsibleCLI execute = AnsibleCLI.builder()
            .id(IdUtils.create())
            .type(AnsibleCLI.class.getName())
            .docker(
                DockerOptions.builder()
                    .image("cytopia/ansible:latest-tools")
                    .entryPoint(Collections.emptyList())
                    .build()
            )
            .env(Property.ofValue(Map.of("ANSIBLE_CALLBACK_PLUGINS", "/tmp/othercb")))
            .beforeCommands(Property.ofValue(List.of("mkdir -p /tmp/othercb")))
            .inputFiles(
                Map.of(
                    "inventory.ini",
                    "localhost ansible_connection=local",

                    "ansible/playbook.yml",
                    """
                        ---
                        - hosts: localhost
                          gather_facts: false
                          tasks:
                            - name: Report serial number
                              ansible.builtin.debug:
                                msg:
                                  serial_number: "SN-12345"
                        """
                )
            )
            .commands(
                Property.ofValue(
                    List.of(
                        "ansible-playbook -i inventory.ini ansible/playbook.yml"
                    )
                )
            )
            .resultsStorage(Property.ofValue(AnsibleCLI.ResultsStorage.INLINE))
            .build();

        RunContext runContext = TestsUtils.mockRunContext(runContextFactory, execute, Map.of());

        AnsibleCLI.AnsibleOutput runOutput = execute.run(runContext);

        assertThat(runOutput.getExitCode(), is(0));

        var outputs = hostResults(runOutput);
        assertThat(outputs, is(not(empty())));

        Map<String, Object> msg = (Map<String, Object>) outputs.getFirst().get("msg");
        assertThat(msg.get("serial_number"), is("SN-12345"));

        assertThat(runOutput.getPlaybooks(), is(not(empty())));
    }

    // issue #120: defining assets must not affect output capture; both must work in the same run.
    @Test
    @SuppressWarnings("unchecked")
    void run_capturesOutputs_andEmitsAssets_together_issue120() throws Exception {
        assetManagerFactory.reset();

        AnsibleCLI execute = AnsibleCLI.builder()
            .id(IdUtils.create())
            .type(AnsibleCLI.class.getName())
            .docker(
                DockerOptions.builder()
                    .image("cytopia/ansible:latest-tools")
                    .entryPoint(Collections.emptyList())
                    .build()
            )
            .assets(new AssetsDeclaration(true, null, null))
            .inputFiles(
                Map.of(
                    "inventory.ini",
                    "[all]\nlocalhost ansible_connection=local\n",

                    "playbook.yml",
                    """
                        ---
                        - hosts: all
                          gather_facts: false
                          tasks:
                            - name: Report serial number
                              ansible.builtin.debug:
                                msg:
                                  serial_number: "SN-12345"
                        """
                )
            )
            .commands(Property.ofValue(List.of("ansible-playbook -i inventory.ini playbook.yml")))
            .resultsStorage(Property.ofValue(AnsibleCLI.ResultsStorage.INLINE))
            .build();

        RunContext runContext = TestsUtils.mockRunContext(runContextFactory, execute, Map.of());

        AnsibleCLI.AnsibleOutput runOutput = execute.run(runContext);

        // outputs are captured even though assets are defined
        assertThat(runOutput.getExitCode(), is(0));
        var outputs = hostResults(runOutput);
        assertThat(outputs, is(not(empty())));
        Map<String, Object> msg = (Map<String, Object>) outputs.getFirst().get("msg");
        assertThat(msg.get("serial_number"), is("SN-12345"));

        // and the asset is emitted alongside, in the same run
        var emitted = assetManagerFactory.emitter().emitted();
        assertThat(emitted.size(), is(1));
        assertThat(
            emitted.getFirst().inputs().stream().map(AssetIdentifier::id).toList(),
            contains("localhost")
        );
    }

    // -------------------------------------------------------------------------
    // issue #123: Ansible warnings, and live task output
    // -------------------------------------------------------------------------

    // ansible-core writes every `[WARNING]:` to stderr, and core's default log consumer logs
    // stderr at ERROR without looking at it, so a run that exits 0 used to be a wall of ERROR
    // rows. The plugin's own consumer reclassifies them.
    @Test
    void run_ansibleWarnings_areLoggedAtWarnAndNothingAtError() throws Exception {
        AnsibleCLI execute = AnsibleCLI.builder()
            .id(IdUtils.create())
            .type(AnsibleCLI.class.getName())
            .docker(
                DockerOptions.builder()
                    .image("cytopia/ansible:latest-tools")
                    .entryPoint(Collections.emptyList())
                    .build()
            )
            .inputFiles(
                Map.of(
                    "playbooks/playbook-warning.yml", storage.put(
                        TenantService.MAIN_TENANT,
                        null,
                        URI.create("/" + IdUtils.create() + ".ion"),
                        this.getClass().getClassLoader().getResourceAsStream("playbooks/playbook-warning.yml")
                    ).toString()
                )
            )
            // deliberately no -i: that is what makes ansible-core warn
            .commands(Property.ofValue(List.of("ansible-playbook playbooks/playbook-warning.yml")))
            .build();

        RunContext runContext = TestsUtils.mockRunContext(runContextFactory, execute, Map.of());

        List<LogEntry> logs = new CopyOnWriteArrayList<>();
        Flux<LogEntry> receive = TestsUtils.receive(logQueue, l -> logs.add(l.getLeft()));

        AnsibleCLI.AnsibleOutput runOutput = execute.run(runContext);
        assertThat(runOutput.getExitCode(), is(0));

        LogAwait.awaitLog(logs, l -> l.getMessage() != null && l.getMessage().contains("[WARNING]"));
        receive.blockLast();

        List<LogEntry> snapshot = List.copyOf(logs);

        List<LogEntry> warnings = snapshot.stream()
            .filter(l -> l.getMessage() != null && l.getMessage().contains("[WARNING]"))
            .toList();
        assertThat(warnings, is(not(empty())));
        assertThat(warnings.stream().allMatch(l -> l.getLevel() == Level.WARN), is(true));

        // the whole point of the report: a successful playbook logs nothing at ERROR
        List<String> errors = snapshot.stream()
            .filter(l -> l.getLevel() == Level.ERROR)
            .map(LogEntry::getMessage)
            .toList();
        assertThat(errors, is(empty()));
    }

    // Without streamLogs the bundled callback stays muted and nothing is logged until the command
    // returns, so a long playbook looks stalled.
    @Test
    void run_withStreamLogs_streamsPlayAndTaskOutput() throws Exception {
        AnsibleCLI execute = AnsibleCLI.builder()
            .id(IdUtils.create())
            .type(AnsibleCLI.class.getName())
            .docker(
                DockerOptions.builder()
                    .image("cytopia/ansible:latest-tools")
                    .entryPoint(Collections.emptyList())
                    .build()
            )
            .streamLogs(Property.ofValue(true))
            .inputFiles(
                Map.of(
                    "playbooks/playbook.yml", storage.put(
                        TenantService.MAIN_TENANT,
                        null,
                        URI.create("/" + IdUtils.create() + ".ion"),
                        this.getClass().getClassLoader().getResourceAsStream("playbooks/playbook.yml")
                    ).toString()
                )
            )
            .commands(Property.ofValue(List.of("ansible-playbook -i localhost -c local playbooks/playbook.yml")))
            .build();

        RunContext runContext = TestsUtils.mockRunContext(runContextFactory, execute, Map.of());

        List<LogEntry> logs = new CopyOnWriteArrayList<>();
        Flux<LogEntry> receive = TestsUtils.receive(logQueue, l -> logs.add(l.getLeft()));

        AnsibleCLI.AnsibleOutput runOutput = execute.run(runContext);
        assertThat(runOutput.getExitCode(), is(0));

        LogAwait.awaitLog(logs, l -> l.getMessage() != null && l.getMessage().startsWith("TASK ["));
        receive.blockLast();

        List<LogEntry> snapshot = List.copyOf(logs);

        assertThat(snapshot.stream().anyMatch(l -> l.getMessage() != null && l.getMessage().startsWith("PLAY [")), is(true));
        assertThat(
            snapshot.stream()
                .filter(l -> l.getMessage() != null && l.getMessage().startsWith("TASK ["))
                .allMatch(l -> l.getLevel() == Level.INFO),
            is(true)
        );

        // streaming must not change what the task captures
        assertThat(hostResults(runOutput), is(not(empty())));
    }

    // streamLogs re-enables the callback's own rendering, which dumps a failed host's result. In
    // EXPLICIT mode that payload must stay redacted in the streamed output too.
    @Test
    void run_withStreamLogsAndExplicitOutputs_doesNotStreamHostPayloads() throws Exception {
        AnsibleCLI execute = AnsibleCLI.builder()
            .id(IdUtils.create())
            .type(AnsibleCLI.class.getName())
            .docker(
                DockerOptions.builder()
                    .image("cytopia/ansible:latest-tools")
                    .entryPoint(Collections.emptyList())
                    .build()
            )
            .streamLogs(Property.ofValue(true))
            .outputsMode(Property.ofValue(AnsibleCLI.OutputsMode.EXPLICIT))
            .inputFiles(
                Map.of(
                    "playbooks/playbook-stream-logs-failure.yml", storage.put(
                        TenantService.MAIN_TENANT,
                        null,
                        URI.create("/" + IdUtils.create() + ".ion"),
                        this.getClass().getClassLoader().getResourceAsStream("playbooks/playbook-stream-logs-failure.yml")
                    ).toString()
                )
            )
            .commands(Property.ofValue(List.of("ansible-playbook -i localhost -c local playbooks/playbook-stream-logs-failure.yml")))
            .build();

        RunContext runContext = TestsUtils.mockRunContext(runContextFactory, execute, Map.of());

        List<LogEntry> logs = new CopyOnWriteArrayList<>();
        Flux<LogEntry> receive = TestsUtils.receive(logQueue, l -> logs.add(l.getLeft()));

        AnsibleCLI.AnsibleOutput runOutput = execute.run(runContext);

        // ignore_errors keeps the run green
        assertThat(runOutput.getExitCode(), is(0));

        LogAwait.awaitLog(logs, l -> l.getMessage() != null && l.getMessage().startsWith("TASK ["));
        receive.blockLast();

        List<LogEntry> snapshot = List.copyOf(logs);

        // the streamed rendering ran, so the absence of the canary below is not vacuous
        assertThat(snapshot.stream().anyMatch(l -> l.getMessage() != null && l.getMessage().startsWith("TASK [")), is(true));
        assertThat(snapshot.stream().anyMatch(l -> l.getMessage() != null && l.getMessage().contains("FAILED!")), is(true));

        // the failed task's stdout never reaches the logs
        assertThat(
            snapshot.stream().filter(l -> l.getMessage() != null && l.getMessage().contains("CANARY_STREAM_LOGS_9931")).toList(),
            is(empty())
        );
    }

    // The rejoin has to survive the runner's log pipeline, which splits and re-assembles stderr
    // frames. ansible-core 2.21 in the current image no longer wraps warnings, so feed the exact
    // two stderr lines 2.15.13 emits (the version the report came from) through it instead.
    @Test
    void run_wrappedWarningOnStderr_bothLinesAreWarnAndNothingIsError() throws Exception {
        AnsibleCLI execute = AnsibleCLI.builder()
            .id(IdUtils.create())
            .type(AnsibleCLI.class.getName())
            .docker(
                DockerOptions.builder()
                    .image("cytopia/ansible:latest-tools")
                    .entryPoint(Collections.emptyList())
                    .build()
            )
            .commands(
                Property.ofValue(
                    List.of(
                        "printf '%s\\n%s\\n' "
                            + "'[WARNING]: Collection community.general does not support Ansible version' "
                            + "'2.15.13' >&2"
                    )
                )
            )
            .build();

        RunContext runContext = TestsUtils.mockRunContext(runContextFactory, execute, Map.of());

        List<LogEntry> logs = new CopyOnWriteArrayList<>();
        Flux<LogEntry> receive = TestsUtils.receive(logQueue, l -> logs.add(l.getLeft()));

        AnsibleCLI.AnsibleOutput runOutput = execute.run(runContext);
        assertThat(runOutput.getExitCode(), is(0));

        LogAwait.awaitLog(logs, l -> l.getMessage() != null && l.getMessage().startsWith("[WARNING]"));
        receive.blockLast();

        // the echoed command carries the literal prefix too, so anchor on the start of the line
        List<LogEntry> warnings = List.copyOf(logs).stream()
            .filter(l -> l.getMessage() != null && l.getMessage().startsWith("[WARNING]"))
            .toList();

        // the prefixed line and the prefix-less continuation both reach WARN, and neither the
        // fragment nor anything else lands at ERROR
        assertThat(warnings, hasSize(1));
        assertThat(warnings.getFirst().getLevel(), is(Level.WARN));
        assertThat(byMessage(logs, "2.15.13").getLevel(), is(Level.WARN));
        assertThat(
            List.copyOf(logs).stream().filter(l -> l.getLevel() == Level.ERROR).toList(),
            is(empty())
        );
    }

    private static LogEntry byMessage(List<LogEntry> logs, String message) {
        return List.copyOf(logs).stream()
            .filter(l -> message.equals(l.getMessage()))
            .findFirst()
            .orElseThrow(() -> new AssertionError("no log with message: " + message));
    }

    // streamLogs makes CallbackBase._handle_exception reachable for the first time. It renders
    // result['exception'] outside _dump_results: on core 2.15 that is the exception's own message
    // at default verbosity ("The error was: ...") and the full traceback at -vvv, so EXPLICIT mode
    // has to intercept it separately. The override does not look at verbosity, so it covers both.
    // What is asserted here is that the interception fires, because the default image ships core
    // 2.21, which prints nothing from that path and so cannot be caught leaking. Demonstrating the
    // leak itself would need an image pinned to an older core.
    @Test
    void run_withStreamLogsAndExplicitOutputs_redactsTheExceptionRendering() throws Exception {
        AnsibleCLI execute = AnsibleCLI.builder()
            .id(IdUtils.create())
            .type(AnsibleCLI.class.getName())
            .docker(
                DockerOptions.builder()
                    .image("cytopia/ansible:latest-tools")
                    .entryPoint(Collections.emptyList())
                    .build()
            )
            .streamLogs(Property.ofValue(true))
            .outputsMode(Property.ofValue(AnsibleCLI.OutputsMode.EXPLICIT))
            .inputFiles(
                Map.of(
                    "playbooks/playbook-stream-logs-exception.yml", storage.put(
                        TenantService.MAIN_TENANT,
                        null,
                        URI.create("/" + IdUtils.create() + ".ion"),
                        this.getClass().getClassLoader().getResourceAsStream("playbooks/playbook-stream-logs-exception.yml")
                    ).toString(),
                    "library/boom.py", storage.put(
                        TenantService.MAIN_TENANT,
                        null,
                        URI.create("/" + IdUtils.create() + ".ion"),
                        this.getClass().getClassLoader().getResourceAsStream("library/boom.py")
                    ).toString()
                )
            )
            .commands(Property.ofValue(List.of("ansible-playbook -i localhost -c local playbooks/playbook-stream-logs-exception.yml")))
            .build();

        RunContext runContext = TestsUtils.mockRunContext(runContextFactory, execute, Map.of());

        List<LogEntry> logs = new CopyOnWriteArrayList<>();
        Flux<LogEntry> receive = TestsUtils.receive(logQueue, l -> logs.add(l.getLeft()));

        AnsibleCLI.AnsibleOutput runOutput = execute.run(runContext);

        // ignore_errors keeps the run green
        assertThat(runOutput.getExitCode(), is(0));

        LogAwait.awaitLog(logs, l -> l.getMessage() != null && l.getMessage().contains("outputsMode is EXPLICIT"));
        receive.blockLast();

        List<LogEntry> snapshot = List.copyOf(logs);

        // _handle_exception was reached with an exception present, and our override answered it
        assertThat(snapshot.stream().anyMatch(l -> l.getMessage() != null && l.getMessage().contains("outputsMode is EXPLICIT")), is(true));

        // no traceback frame reaches the logs
        assertThat(
            snapshot.stream().filter(l -> l.getMessage() != null && l.getMessage().contains("frame_named_canary_7742")).toList(),
            is(empty())
        );

        // the failure reason is kept on purpose in EXPLICIT mode, so a redacted run stays debuggable
        assertThat(snapshot.stream().anyMatch(l -> l.getMessage() != null && l.getMessage().contains("module failed on purpose")), is(true));
    }

    // issue #147: a failed task must say why in the logs, including failed loop items
    private record RunWithLogs(AnsibleCLI.AnsibleOutput output, List<String> messages) {
        boolean anyContains(String text) {
            return messages.stream().anyMatch(m -> m.contains(text));
        }
    }

    private RunWithLogs runInlinePlaybook(String tasksYaml, AnsibleCLI.LogsMode logsMode, AnsibleCLI.OutputsMode outputsMode, String awaited) throws Exception {
        return runInlinePlaybook(tasksYaml, logsMode, outputsMode, awaited, false);
    }

    private RunWithLogs runFailingInlinePlaybook(String tasksYaml, String awaited) throws Exception {
        return runInlinePlaybook(tasksYaml, AnsibleCLI.LogsMode.SUMMARY, AnsibleCLI.OutputsMode.ALL, awaited, true);
    }

    private RunWithLogs runInlinePlaybook(String tasksYaml, AnsibleCLI.LogsMode logsMode, AnsibleCLI.OutputsMode outputsMode, String awaited, boolean expectFailure) throws Exception {
        return runInlinePlaybook(tasksYaml, logsMode, outputsMode, awaited, expectFailure, "localhost ansible_connection=local\n", "localhost");
    }

    private RunWithLogs runInlinePlaybook(String tasksYaml, AnsibleCLI.LogsMode logsMode, AnsibleCLI.OutputsMode outputsMode, String awaited, boolean expectFailure, String inventory,
        String hosts) throws Exception {
        var playbook = "{% verbatim %}\n- hosts: " + hosts + "\n  gather_facts: false\n  tasks:\n" + tasksYaml + "\n{% endverbatim %}\n";
        AnsibleCLI execute = AnsibleCLI.builder()
            .id(IdUtils.create())
            .type(AnsibleCLI.class.getName())
            .docker(DockerOptions.builder().image(ANSIBLE_IMAGE).entryPoint(Collections.emptyList()).build())
            .logsMode(Property.ofValue(logsMode))
            .outputsMode(Property.ofValue(outputsMode))
            .inputFiles(Map.of("inventory.ini", inventory, "playbook.yml", playbook))
            .commands(Property.ofValue(List.of("ansible-playbook -i inventory.ini playbook.yml")))
            .build();

        var context = TestsUtils.mockRunContext(runContextFactory, execute, Map.of());
        var executionId = ((Map<?, ?>) context.getVariables().get("execution")).get("id");

        List<LogEntry> logs = new CopyOnWriteArrayList<>();
        // The log queue is shared by every test, and per-host lines use their own taskId, so filter on the execution.
        Flux<LogEntry> receive = TestsUtils.receive(logQueue, l ->
        {
            if (executionId.equals(l.getLeft().getExecutionId())) {
                logs.add(l.getLeft());
            }
        });

        AnsibleCLI.AnsibleOutput output = null;
        if (expectFailure) {
            assertThrows(RunnableTaskException.class, () -> execute.run(context));
        } else {
            output = execute.run(context);
        }

        LogAwait.awaitLog(logs, l -> l.getMessage() != null && l.getMessage().contains(awaited));
        receive.blockLast();

        return new RunWithLogs(output, List.copyOf(logs).stream().map(LogEntry::getMessage).filter(Objects::nonNull).toList());
    }

    private static String failingLoopTask(String extra) {
        return """
                - name: Loop with one failing item
                  ansible.builtin.shell: "if [ {{ item }} -eq 3 ]; then echo 'boom on item 3' >&2; exit 2; fi; echo ok {{ item }}"
                  loop: [1, 2, 3, 4]
                  ignore_errors: true
            """ + extra;
    }

    @Test
    void run_failedLoopItem_fullMode_keepsFailedFlagAndStderrInLightResult() throws Exception {
        var run = runInlinePlaybook(failingLoopTask(""), AnsibleCLI.LogsMode.FULL, AnsibleCLI.OutputsMode.ALL, "boom on item 3");

        assertThat(run.anyContains("boom on item 3"), is(true));
        var items = loopItems(run.output().getPlaybooks().getFirst());
        assertThat(items.get(2).get("failed"), is(true));
        assertThat((String) items.get(2).get("stderr"), containsString("boom on item 3"));
        assertThat(items.get(2).get("item"), is("3"));
        assertThat(items.get(0).get("failed"), is(not(true)));
        assertThat(items.get(0).containsKey("item"), is(false));

        var stored = readResults(run.output().getResultsUri());
        assertThat(firstHostResult(stored.get(0)).get("results").get(2).get("failed").asBoolean(), is(true));
    }

    @Test
    void run_failedLoopItem_summaryMode_logsItemLineWithRcAndStderr() throws Exception {
        var run = runInlinePlaybook(failingLoopTask(""), AnsibleCLI.LogsMode.SUMMARY, AnsibleCLI.OutputsMode.ALL, "(item=3)");

        assertThat(run.messages(), hasItem("[localhost] failed (item=3) => The command exited with a non-zero return code. (rc=2) | stderr: boom on item 3"));
        assertThat(run.anyContains("(item=1)"), is(false));
    }

    @Test
    void run_failedWhenFalseItem_isNotLoggedAsFailed() throws Exception {
        var tasks = """
                - name: Non-zero rc that is not a failure
                  ansible.builtin.shell: "echo noise >&2; exit 2"
                  loop: [1, 2]
                  failed_when: false
            """;
        var run = runInlinePlaybook(tasks, AnsibleCLI.LogsMode.SUMMARY, AnsibleCLI.OutputsMode.ALL, "[localhost] ok");

        assertThat(run.anyContains("failed (item="), is(false));
        for (var item : loopItems(run.output().getPlaybooks().getFirst())) {
            assertThat(item.get("failed"), is(not(true)));
            assertThat(item.containsKey("stderr"), is(false));
        }
    }

    @Test
    void run_failedShell_summaryMode_logsRcAndStderr() throws Exception {
        var tasks = """
                - name: Plain failure
                  ansible.builtin.shell: "echo oops >&2; exit 3"
                  ignore_errors: true
            """;
        var run = runInlinePlaybook(tasks, AnsibleCLI.LogsMode.SUMMARY, AnsibleCLI.OutputsMode.ALL, "[localhost] ignored");

        assertThat(run.messages(), hasItem("[localhost] ignored => The command exited with a non-zero return code. (rc=3) | stderr: oops"));
    }

    @Test
    void run_failedShellWithoutIgnoreErrors_failsAndLogsRcAndStderr() throws Exception {
        var tasks = """
                - name: Plain failing shell
                  ansible.builtin.shell: "echo partial output; echo 'disk quota exceeded' >&2; exit 3"
            """;
        var run = runFailingInlinePlaybook(tasks, "[localhost] failed");

        assertThat(run.messages(), hasItem("[localhost] failed => The command exited with a non-zero return code. (rc=3) | stderr: disk quota exceeded"));
    }

    @Test
    void run_failedLoopItemWithoutIgnoreErrors_failsAndLogsItemLine() throws Exception {
        var tasks = """
                - name: Loop with one failing item
                  ansible.builtin.shell: "if [ {{ item }} -eq 3 ]; then echo 'boom on item 3' >&2; exit 2; fi; echo ok {{ item }}"
                  loop: [1, 2, 3, 4]
            """;
        var run = runFailingInlinePlaybook(tasks, "(item=3)");

        assertThat(run.messages(), hasItem("[localhost] failed (item=3) => The command exited with a non-zero return code. (rc=2) | stderr: boom on item 3"));
    }

    @Test
    void run_failedLoopItem_explicitMode_logsNoStderrNorItemLines() throws Exception {
        var run = runInlinePlaybook(failingLoopTask(""), AnsibleCLI.LogsMode.SUMMARY, AnsibleCLI.OutputsMode.EXPLICIT, "[localhost] ignored");

        assertThat(run.anyContains("stderr:"), is(false));
        assertThat(run.anyContains("(item="), is(false));
        assertThat(run.anyContains("boom on item 3"), is(false));
    }

    @Test
    void run_noLogTasks_doNotLeakStderrOrItemValue() throws Exception {
        var tasks = """
                - name: Censored plain failure
                  ansible.builtin.shell: "echo SECRETERR >&2; exit 3"
                  no_log: true
                  ignore_errors: true
                - name: Censored loop failure
                  ansible.builtin.shell: "echo SECRETERR >&2; exit 3"
                  loop: [SECRETITEM]
                  no_log: true
                  ignore_errors: true
                - name: Marker
                  ansible.builtin.debug:
                    msg: marker-after-no-log
            """;
        var run = runInlinePlaybook(tasks, AnsibleCLI.LogsMode.SUMMARY, AnsibleCLI.OutputsMode.ALL, "[localhost] ok");

        assertThat(run.anyContains("[localhost] failed"), is(true));
        assertThat(run.anyContains("SECRETERR"), is(false));
        assertThat(run.anyContains("SECRETITEM"), is(false));
        var stored = readResults(run.output().getResultsUri()).toString();
        var inline = run.output().getPlaybooks().toString();
        assertThat(stored, not(containsString("SECRETERR")));
        assertThat(stored, not(containsString("SECRETITEM")));
        assertThat(inline, not(containsString("SECRETERR")));
        assertThat(inline, not(containsString("SECRETITEM")));
    }

    @Test
    void run_failedLoopItemsOnTwoHosts_areAttributedToTheirOwnHost() throws Exception {
        var tasks = """
                - name: Per-host failing item
                  ansible.builtin.shell: "if [ '{{ inventory_hostname }}-{{ item }}' = 'h1-1' ] || [ '{{ inventory_hostname }}-{{ item }}' = 'h2-3' ]; then echo 'bad {{ inventory_hostname }} {{ item }}' >&2; exit 2; fi"
                  loop: [1, 2, 3]
                  ignore_errors: true
            """;
        var run = runInlinePlaybook(
            tasks, AnsibleCLI.LogsMode.SUMMARY, AnsibleCLI.OutputsMode.ALL, "[h2] failed (item=3)", false,
            "h1 ansible_connection=local\nh2 ansible_connection=local\n", "all"
        );

        var failure = "=> The command exited with a non-zero return code. (rc=2) | stderr: bad ";
        assertThat(run.messages(), hasItem("[h1] failed (item=1) " + failure + "h1 1"));
        assertThat(run.messages(), hasItem("[h2] failed (item=3) " + failure + "h2 3"));
        assertThat(run.anyContains("[h1] failed (item=3)"), is(false));
        assertThat(run.anyContains("[h2] failed (item=1)"), is(false));
    }

    @Test
    void run_failedLoopItem_labelIsCappedAndHonorsLoopControlLabel() throws Exception {
        var tasks = """
                - name: Long item
                  ansible.builtin.shell: "exit 1"
                  loop: ["{{ 'x' * 300 }}"]
                  ignore_errors: true
                - name: Labelled item
                  ansible.builtin.shell: "exit 1"
                  loop: [3]
                  loop_control:
                    label: "lbl-{{ item }}"
                  ignore_errors: true
            """;
        var run = runInlinePlaybook(tasks, AnsibleCLI.LogsMode.SUMMARY, AnsibleCLI.OutputsMode.ALL, "(item=lbl-3)");

        assertThat(run.messages().stream().anyMatch(m -> m.contains("(item=" + "x".repeat(256) + ")")), is(true));
        assertThat(run.anyContains("x".repeat(257)), is(false));
        var tasksOut = run.output().getPlaybooks().getFirst().getPlays().getFirst().getTasks();
        for (var task : tasksOut) {
            @SuppressWarnings("unchecked")
            var item = ((List<Map<String, Object>>) ((Map<String, Object>) task.getHosts().getFirst().getResult()).get("results")).getFirst();
            assertThat(((String) item.get("item")).length(), lessThanOrEqualTo(256));
        }
    }

    // Item events and results[] cannot be made to disagree with a real playbook, so the callback is
    // driven directly from a command running in the same image.
    @Test
    void run_callbackCountMismatch_keepsKeyBasedFailureFlags() throws Exception {
        var script = """
            import importlib.util, sys
            from types import SimpleNamespace as NS
            spec = importlib.util.spec_from_file_location("kestra_logger", "callback_plugins/kestra_logger.py")
            mod = importlib.util.module_from_spec(spec)
            spec.loader.exec_module(mod)
            cb = mod.CallbackModule()
            task = NS(_uuid="t1", action="shell")
            res = NS(_task=task, _host=NS(get_name=lambda: "h1"))
            cb._track_item_event(res, True)
            payload = {"results": [{"rc": 0}, {"rc": 0}, {"rc": 0}]}
            cb._mark_failed_items(res, "h1", payload)
            assert all("failed" not in i for i in payload["results"]), payload

            cb._track_item_event(res, False)
            cb._track_item_event(res, True)
            payload = {"results": [{"rc": 0}, {"rc": 2}]}
            cb._mark_failed_items(res, "h1", payload)
            assert [i.get("failed") for i in payload["results"]] == [None, True], payload

            light = cb._light_result({"results": [{"failed": True, "stderr": "e", "item": 5}, {"rc": 2, "stderr": "ignored"}]}, False)
            assert light["results"][0]["stderr"] == "e" and light["results"][0]["item"] == "5", light
            assert "stderr" not in light["results"][1], light
            """;
        AnsibleCLI execute = AnsibleCLI.builder()
            .id(IdUtils.create())
            .type(AnsibleCLI.class.getName())
            .docker(DockerOptions.builder().image(ANSIBLE_IMAGE).entryPoint(Collections.emptyList()).build())
            .inputFiles(Map.of("check.py", script))
            .commands(Property.ofValue(List.of("ansible-playbook --version >/dev/null && python3 check.py")))
            .build();

        var output = execute.run(TestsUtils.mockRunContext(runContextFactory, execute, Map.of()));

        assertThat(output.getExitCode(), is(0));
    }

    @Test
    void run_failedLoopItemWithRetries_isNotShifted() throws Exception {
        var tasks = """
                - name: Retried loop
                  ansible.builtin.shell: "if [ {{ item }} -eq 2 ]; then echo 'bad item' >&2; exit 1; fi; echo ok"
                  loop: [1, 2, 3]
                  register: r
                  until: r.rc == 0
                  retries: 2
                  delay: 0
                  ignore_errors: true
            """;
        var run = runInlinePlaybook(tasks, AnsibleCLI.LogsMode.SUMMARY, AnsibleCLI.OutputsMode.ALL, "(item=2)");

        assertThat(run.messages(), hasItem("[localhost] failed (item=2) => The command exited with a non-zero return code. (rc=1) | stderr: bad item"));
        var items = loopItems(run.output().getPlaybooks().getFirst());
        assertThat(items.get(1).get("failed"), is(true));
        assertThat(items.get(0).get("failed"), is(not(true)));
        assertThat(items.get(2).get("failed"), is(not(true)));
    }

    // issue #135: galaxyDependencies/pythonDependencies install into a working-directory subtree
    // and are cached across runs, instead of the image's default (and per-command-ephemeral)
    // ~/.ansible/collections and virtual environment.
    @Test
    @EnabledIf(value = "isGalaxyAvailable", disabledReason = "Ansible Galaxy is unavailable")
    void run_withGalaxyDependencies_installsAndCachesOnSecondRun() throws Exception {
        List<String> galaxyDependencies = List.of("community.general:10.7.0");
        // 10.7.0 is older than the image-bundled 13.3.0: a match here proves the pinned version
        // was actually installed and resolved ahead of the bundled one, not just "already satisfied".
        List<String> verify = List.of("ansible-galaxy collection list community.general | grep -q 10.7.0");

        AnsibleCLI firstRun = AnsibleCLI.builder()
            .id(IdUtils.create())
            .type(AnsibleCLI.class.getName())
            .docker(DockerOptions.builder().image(ANSIBLE_IMAGE).entryPoint(Collections.emptyList()).build())
            .galaxyDependencies(Property.ofValue(galaxyDependencies))
            .commands(Property.ofValue(verify))
            .build();
        RunContext firstContext = TestsUtils.mockRunContext(runContextFactory, firstRun, Map.of());

        // storage-local persists across test runs on the same machine: purge any cache entry a
        // previous run of this same test may have left, so "first run" is reliably a miss.
        String expectedHash = AnsibleDependencyCache.computeHash(
            firstRun.getTaskRunner().getType(), ANSIBLE_IMAGE, galaxyDependencies, List.of(), null, null
        );
        firstContext.storage().deleteCacheFile(AnsibleDependencyCache.CACHE_ID, expectedHash);

        ScriptOutput out1 = firstRun.run(firstContext);
        assertThat(out1.getExitCode(), is(0));
        assertThat(firstContext.metrics().stream().anyMatch(m -> m.getName().equals(AnsibleCLI.METRIC_CACHE_UPLOAD)), is(true));
        assertThat(firstContext.metrics().stream().anyMatch(m -> m.getName().equals(AnsibleCLI.METRIC_CACHE_DOWNLOAD)), is(false));

        AnsibleCLI secondRun = AnsibleCLI.builder()
            .id(IdUtils.create())
            .type(AnsibleCLI.class.getName())
            .docker(DockerOptions.builder().image(ANSIBLE_IMAGE).entryPoint(Collections.emptyList()).build())
            .galaxyDependencies(Property.ofValue(galaxyDependencies))
            .commands(Property.ofValue(verify))
            .build();
        RunContext secondContext = TestsUtils.mockRunContext(runContextFactory, secondRun, Map.of());

        ScriptOutput out2 = secondRun.run(secondContext);
        assertThat(out2.getExitCode(), is(0));
        assertThat(secondContext.metrics().stream().anyMatch(m -> m.getName().equals(AnsibleCLI.METRIC_CACHE_DOWNLOAD)), is(true));
        assertThat(secondContext.metrics().stream().anyMatch(m -> m.getName().equals(AnsibleCLI.METRIC_CACHE_UPLOAD)), is(false));
    }

    // issue #135: a requirements.yml coming from namespace files must be loaded onto the worker
    // before the cache key is computed (namespace files used to load lazily, per command).
    @Test
    @EnabledIf(value = "isGalaxyAvailable", disabledReason = "Ansible Galaxy is unavailable")
    void run_requirementsYmlFromNamespaceFiles_hitsCacheOnSecondRun() throws Exception {
        String requirementsYml = """
            ---
            roles:
              - name: geerlingguy.docker
            """;
        // Use a role rather than a collection: roles are never bundled with Ansible, so a
        // successful `ansible-galaxy role list` for it proves the install actually ran.
        List<String> verify = List.of("ansible-galaxy role list geerlingguy.docker");

        AnsibleCLI firstRun = AnsibleCLI.builder()
            .id(IdUtils.create())
            .type(AnsibleCLI.class.getName())
            .docker(DockerOptions.builder().image(ANSIBLE_IMAGE).entryPoint(Collections.emptyList()).build())
            .namespaceFiles(NamespaceFiles.builder().build())
            .commands(Property.ofValue(verify))
            .build();
        RunContext firstContext = TestsUtils.mockRunContext(runContextFactory, firstRun, Map.of());

        namespaceFactory.of(TenantService.MAIN_TENANT, firstContext.flowInfo().namespace(), storage)
            .putFile(Path.of("/requirements.yml"), new ByteArrayInputStream(requirementsYml.getBytes(StandardCharsets.UTF_8)));

        String expectedHash = AnsibleDependencyCache.computeHash(
            firstRun.getTaskRunner().getType(), ANSIBLE_IMAGE, List.of(), List.of(),
            Files.writeString(Files.createTempFile("requirements", ".yml"), requirementsYml), null
        );
        firstContext.storage().deleteCacheFile(AnsibleDependencyCache.CACHE_ID, expectedHash);

        ScriptOutput out1 = firstRun.run(firstContext);
        assertThat(out1.getExitCode(), is(0));
        assertThat(firstContext.metrics().stream().anyMatch(m -> m.getName().equals(AnsibleCLI.METRIC_CACHE_UPLOAD)), is(true));

        AnsibleCLI secondRun = AnsibleCLI.builder()
            .id(IdUtils.create())
            .type(AnsibleCLI.class.getName())
            .docker(DockerOptions.builder().image(ANSIBLE_IMAGE).entryPoint(Collections.emptyList()).build())
            .namespaceFiles(NamespaceFiles.builder().build())
            .commands(Property.ofValue(verify))
            .build();
        RunContext secondContext = TestsUtils.mockRunContext(runContextFactory, secondRun, Map.of());

        ScriptOutput out2 = secondRun.run(secondContext);
        assertThat(out2.getExitCode(), is(0));
        assertThat(secondContext.metrics().stream().anyMatch(m -> m.getName().equals(AnsibleCLI.METRIC_CACHE_DOWNLOAD)), is(true));
    }

    // issue #135: before this fix, each command ran in its own container and auto-install only ran
    // before the first, so a second command never saw what the first one installed.
    @Test
    @EnabledIf(value = "isGalaxyAvailable", disabledReason = "Ansible Galaxy is unavailable")
    void run_multiCommand_secondCommandSeesCollectionInstalledByFirst() throws Exception {
        AnsibleCLI execute = AnsibleCLI.builder()
            .id(IdUtils.create())
            .type(AnsibleCLI.class.getName())
            .docker(DockerOptions.builder().image(ANSIBLE_IMAGE).entryPoint(Collections.emptyList()).build())
            .galaxyDependencies(Property.ofValue(List.of("community.general:10.7.0")))
            .commands(
                Property.ofValue(
                    List.of(
                        "true",
                        // Runs in a brand-new container: fails unless the first command's install
                        // landed somewhere this one still resolves.
                        "ansible-galaxy collection list community.general | grep -q 10.7.0"
                    )
                )
            )
            .build();

        RunContext runContext = TestsUtils.mockRunContext(runContextFactory, execute, Map.of());
        // shares its key with the galaxy cache test: purge so command 1 installs instead of restoring
        runContext.storage().deleteCacheFile(
            AnsibleDependencyCache.CACHE_ID,
            AnsibleDependencyCache.computeHash(execute.getTaskRunner().getType(), ANSIBLE_IMAGE, List.of("community.general:10.7.0"), List.of(), null, null)
        );

        ScriptOutput runOutput = execute.run(runContext);

        assertThat(runOutput.getExitCode(), is(0));
        assertThat(runContext.metrics().stream().anyMatch(m -> m.getName().equals(AnsibleCLI.METRIC_CACHE_UPLOAD)), is(true));
    }

    @Test
    void run_beforeCommandsCd_stillInstallsIntoTheWorkingDirTree() throws Exception {
        AnsibleCLI execute = AnsibleCLI.builder()
            .id(IdUtils.create())
            .type(AnsibleCLI.class.getName())
            .docker(DockerOptions.builder().image(ANSIBLE_IMAGE).entryPoint(Collections.emptyList()).build())
            .pythonDependencies(Property.ofValue(List.of("proxmoxer==2.2.0")))
            // unique key per run, and a root-relative file the install must still find after the cd
            .inputFiles(Map.of("requirements.txt", "# cd " + IdUtils.create() + "\n"))
            .beforeCommands(Property.ofValue(List.of("mkdir -p sub && cd sub")))
            .commands(
                Property.ofValue(
                    List.of(
                        "test ! -d .kestra_ansible && python3 -c 'import proxmoxer; print(proxmoxer.__file__)' | grep -q '/.kestra_ansible/python/'"
                    )
                )
            )
            .build();

        RunContext runContext = TestsUtils.mockRunContext(runContextFactory, execute, Map.of());

        ScriptOutput runOutput = execute.run(runContext);

        assertThat(runOutput.getExitCode(), is(0));
        // the marker landed in the root tree, not under sub/, so the install was cached
        assertThat(runContext.metrics().stream().anyMatch(m -> m.getName().equals(AnsibleCLI.METRIC_CACHE_UPLOAD)), is(true));
    }

    @Test
    void run_dependencyCacheTtl_expiredEntryIsRebuilt() throws Exception {
        // comment-only requirements.txt: pip succeeds offline, and the id gives this test its own key
        var requirements = Map.of("requirements.txt", "# ttl " + IdUtils.create() + "\n");

        var seed = runWithRequirements(requirements, Duration.ofSeconds(1));
        assertThat(cacheMetrics(seed), is(List.of(AnsibleCLI.METRIC_CACHE_UPLOAD)));

        Thread.sleep(2_000);

        var expired = runWithRequirements(requirements, Duration.ofSeconds(1));
        assertThat(cacheMetrics(expired), is(List.of(AnsibleCLI.METRIC_CACHE_UPLOAD)));

        // same key under the default TTL: the entry the expired run just rebuilt is restored
        var withinDefaultTtl = runWithRequirements(requirements, null);
        assertThat(cacheMetrics(withinDefaultTtl), is(List.of(AnsibleCLI.METRIC_CACHE_DOWNLOAD)));
    }

    @Test
    void run_dependencyCacheTtlOutOfRange_failsWithActionableMessage() throws Exception {
        var task = AnsibleCLI.builder()
            .id(IdUtils.create())
            .type(AnsibleCLI.class.getName())
            .docker(DockerOptions.builder().image(ANSIBLE_IMAGE).entryPoint(Collections.emptyList()).build())
            .inputFiles(Map.of("requirements.txt", "# ttl bounds " + IdUtils.create() + "\n"))
            .dependencyCacheTtl(Property.ofValue(Duration.ZERO))
            .commands(Property.ofValue(List.of("true")))
            .build();
        var runContext = TestsUtils.mockRunContext(runContextFactory, task, Map.of());

        var e = assertThrows(IllegalArgumentException.class, () -> task.run(runContext));

        assertThat(e.getMessage(), containsString("`dependencyCacheTtl` must be between"));
    }

    @Test
    void run_namespaceFilesGuard_matchesCommandsWrapperContract() throws Exception {
        // mirrors CommandsWrapper.run(): loaded when namespaceFiles is set and not explicitly disabled
        var disabled = namespaceFilesTask(NamespaceFiles.builder().enabled(Property.ofValue(false)).build(), "test ! -f ns-guard.txt");
        var enabledByDefault = namespaceFilesTask(NamespaceFiles.builder().build(), "test -f ns-guard.txt");
        var disabledContext = TestsUtils.mockRunContext(runContextFactory, disabled, Map.of());
        namespaceFactory.of(TenantService.MAIN_TENANT, disabledContext.flowInfo().namespace(), storage)
            .putFile(Path.of("/ns-guard.txt"), new ByteArrayInputStream("x".getBytes(StandardCharsets.UTF_8)));

        assertThat(disabled.run(disabledContext).getExitCode(), is(0));
        assertThat(enabledByDefault.run(TestsUtils.mockRunContext(runContextFactory, enabledByDefault, Map.of())).getExitCode(), is(0));
    }

    @Test
    void run_multiCommand_namespaceFilesAreFreshForEveryCommand() throws Exception {
        var task = AnsibleCLI.builder()
            .id(IdUtils.create())
            .type(AnsibleCLI.class.getName())
            .docker(DockerOptions.builder().image(ANSIBLE_IMAGE).entryPoint(Collections.emptyList()).build())
            .namespaceFiles(NamespaceFiles.builder().build())
            // command 2 must see the namespace copy again, not command 1's edit, as it did before the up-front load
            .commands(Property.ofValue(List.of("echo changed > ns-fresh.txt", "grep -q original ns-fresh.txt")))
            .build();
        var runContext = TestsUtils.mockRunContext(runContextFactory, task, Map.of());
        namespaceFactory.of(TenantService.MAIN_TENANT, runContext.flowInfo().namespace(), storage)
            .putFile(Path.of("/ns-fresh.txt"), new ByteArrayInputStream("original".getBytes(StandardCharsets.UTF_8)));

        assertThat(task.run(runContext).getExitCode(), is(0));
    }

    @Test
    void run_customAnsibleConfigCollectionsPath_staysOnTheSearchPath() throws Exception {
        var task = AnsibleCLI.builder()
            .id(IdUtils.create())
            .type(AnsibleCLI.class.getName())
            .docker(DockerOptions.builder().image(ANSIBLE_IMAGE).entryPoint(Collections.emptyList()).build())
            .ansibleConfig(Property.ofValue("""
                [defaults]
                callback_plugins  = ./callback_plugins
                callbacks_enabled = kestra_logger
                library           = ./library
                collections_path  = ./mycols
                roles_path        = ./myroles
                """))
            // something to install, so the dependency path exports apply
            .inputFiles(Map.of("requirements.txt", "# cfg paths " + IdUtils.create() + "\n"))
            .beforeCommands(
                Property.ofValue(
                    List.of(
                        "ansible-galaxy collection init acme.demo --init-path mycols/ansible_collections >/dev/null",
                        "ansible-galaxy role init myroles/acme_role >/dev/null"
                    )
                )
            )
            .commands(
                Property.ofValue(
                    List.of(
                        "ansible-galaxy collection list acme.demo | grep -q acme.demo && ansible-galaxy role list | grep -q acme_role"
                    )
                )
            )
            .build();
        var runContext = TestsUtils.mockRunContext(runContextFactory, task, Map.of());

        assertThat(task.run(runContext).getExitCode(), is(0));
    }

    @Test
    void dependencyPathExports_fallBackToTheAnsibleCfgPaths(@TempDir Path workingDir) throws Exception {
        Files.writeString(workingDir.resolve(AnsibleCLI.ANSIBLE_CFG), """
            # comment
            [defaults]
            collections_paths: ./mycols:/opt/shared:~/cols
            roles_path = roles$(touch x)
            [galaxy]
            roles_path = ./ignored
            """);

        var exports = String.join("\n", AnsibleCLI.dependencyPathExports(workingDir));

        // deprecated plural key, `:` separator, relative entries anchored, absolute and ~ kept, other sections ignored
        assertThat(exports, containsString("${ANSIBLE_COLLECTIONS_PATH:-$KESTRA_ANSIBLE_ROOT/./mycols:/opt/shared:~/cols}"));
        // shell metacharacters from the cfg are escaped, never expanded
        assertThat(exports, containsString("${ANSIBLE_ROLES_PATH:-$KESTRA_ANSIBLE_ROOT/roles\\$(touch x)}"));
    }

    @Test
    void dependencyPathExports_stayLinearOnAPathologicalCfgLine(@TempDir Path workingDir) throws Exception {
        // 200k chars, no separator: a backtracking key pattern took ~100s on this
        Files.writeString(workingDir.resolve(AnsibleCLI.ANSIBLE_CFG), "[defaults]\nk" + " ".repeat(200_000) + "v\nroles_path = ./r\n");

        var exports = assertTimeoutPreemptively(Duration.ofSeconds(2), () -> String.join("\n", AnsibleCLI.dependencyPathExports(workingDir)));

        assertThat(exports, containsString("${ANSIBLE_ROLES_PATH:-$KESTRA_ANSIBLE_ROOT/./r}"));
    }

    @Test
    void dependencyPathExports_useAnsibleDefaultsWithoutCfgPaths(@TempDir Path workingDir) throws Exception {
        var exports = String.join("\n", AnsibleCLI.dependencyPathExports(workingDir));

        assertThat(exports, containsString("${ANSIBLE_COLLECTIONS_PATH:-$HOME/.ansible/collections:/usr/share/ansible/collections}"));
        assertThat(exports, containsString("${ANSIBLE_ROLES_PATH:-$HOME/.ansible/roles:/usr/share/ansible/roles:/etc/ansible/roles}"));
    }

    private static AnsibleCLI namespaceFilesTask(NamespaceFiles namespaceFiles, String command) {
        return AnsibleCLI.builder()
            .id(IdUtils.create())
            .type(AnsibleCLI.class.getName())
            .docker(DockerOptions.builder().image(ANSIBLE_IMAGE).entryPoint(Collections.emptyList()).build())
            .namespaceFiles(namespaceFiles)
            .commands(Property.ofValue(List.of(command)))
            .build();
    }

    private RunContext runWithRequirements(Map<String, String> inputFiles, Duration ttl) throws Exception {
        var builder = AnsibleCLI.builder()
            .id(IdUtils.create())
            .type(AnsibleCLI.class.getName())
            .docker(DockerOptions.builder().image(ANSIBLE_IMAGE).entryPoint(Collections.emptyList()).build())
            .inputFiles(inputFiles)
            .commands(Property.ofValue(List.of("true")));
        if (ttl != null) {
            builder.dependencyCacheTtl(Property.ofValue(ttl));
        }
        var task = builder.build();
        var runContext = TestsUtils.mockRunContext(runContextFactory, task, Map.of());
        assertThat(task.run(runContext).getExitCode(), is(0));
        return runContext;
    }

    // Only an outage skips: a 4xx still runs the tests so a real API change is not hidden.
    static boolean isGalaxyAvailable() throws InterruptedException {
        var request = HttpRequest.newBuilder(URI.create("https://galaxy.ansible.com/api/"))
            .timeout(Duration.ofSeconds(10))
            .build();
        try (var client = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(10)).build()) {
            return client.send(request, HttpResponse.BodyHandlers.discarding()).statusCode() < 500;
        } catch (IOException e) {
            return false;
        }
    }

    private static List<String> cacheMetrics(RunContext runContext) {
        return runContext.metrics().stream().map(m -> m.getName()).filter(n -> n.startsWith("deps.cache.")).toList();
    }

    @Test
    @EnabledIf(value = "isGalaxyAvailable", disabledReason = "Ansible Galaxy is unavailable")
    void run_dependencyCacheDisabled_neverTouchesCache() throws Exception {
        AnsibleCLI execute = AnsibleCLI.builder()
            .id(IdUtils.create())
            .type(AnsibleCLI.class.getName())
            .docker(DockerOptions.builder().image(ANSIBLE_IMAGE).entryPoint(Collections.emptyList()).build())
            .galaxyDependencies(Property.ofValue(List.of("community.general:10.7.0")))
            .dependencyCacheEnabled(Property.ofValue(false))
            .commands(Property.ofValue(List.of("ansible-galaxy collection list community.general | grep -q 10.7.0")))
            .build();

        RunContext runContext = TestsUtils.mockRunContext(runContextFactory, execute, Map.of());

        ScriptOutput runOutput = execute.run(runContext);

        assertThat(runOutput.getExitCode(), is(0));
        assertThat(runContext.metrics().stream().anyMatch(m -> m.getName().equals(AnsibleCLI.METRIC_CACHE_DOWNLOAD)), is(false));
        assertThat(runContext.metrics().stream().anyMatch(m -> m.getName().equals(AnsibleCLI.METRIC_CACHE_UPLOAD)), is(false));
    }

    @Test
    void run_withPythonDependencies_installsAndCachesOnSecondRun() throws Exception {
        List<String> pythonDependencies = List.of("proxmoxer==2.2.0");
        // the path proves it resolved from the scoped tree, not the image's venv
        List<String> verify = List.of("python3 -c 'import proxmoxer; print(proxmoxer.__file__)' | grep -q .kestra_ansible/python");

        for (int run = 1; run <= 2; run++) {
            AnsibleCLI task = AnsibleCLI.builder()
                .id(IdUtils.create())
                .type(AnsibleCLI.class.getName())
                .docker(DockerOptions.builder().image(ANSIBLE_IMAGE).entryPoint(Collections.emptyList()).build())
                .pythonDependencies(Property.ofValue(pythonDependencies))
                .commands(Property.ofValue(verify))
                .build();
            RunContext context = TestsUtils.mockRunContext(runContextFactory, task, Map.of());
            if (run == 1) {
                // storage-local persists across test runs, so purge to make the first run a miss
                context.storage().deleteCacheFile(
                    AnsibleDependencyCache.CACHE_ID,
                    AnsibleDependencyCache.computeHash(task.getTaskRunner().getType(), ANSIBLE_IMAGE, List.of(), pythonDependencies, null, null)
                );
            }

            assertThat(task.run(context).getExitCode(), is(0));
            boolean uploaded = context.metrics().stream().anyMatch(m -> m.getName().equals(AnsibleCLI.METRIC_CACHE_UPLOAD));
            boolean restored = context.metrics().stream().anyMatch(m -> m.getName().equals(AnsibleCLI.METRIC_CACHE_DOWNLOAD));
            assertThat("run " + run + " uploaded", uploaded, is(run == 1));
            assertThat("run " + run + " restored", restored, is(run == 2));
        }
    }

    @Test
    void run_failedGalaxyInstall_writesNoCache() throws Exception {
        AnsibleCLI execute = AnsibleCLI.builder()
            .id(IdUtils.create())
            .type(AnsibleCLI.class.getName())
            .docker(DockerOptions.builder().image(ANSIBLE_IMAGE).entryPoint(Collections.emptyList()).build())
            .galaxyDependencies(Property.ofValue(List.of("definitely_not_a_namespace.definitely_not_a_collection")))
            .commands(Property.ofValue(List.of("true")))
            .build();

        RunContext runContext = TestsUtils.mockRunContext(runContextFactory, execute, Map.of());

        try {
            execute.run(runContext);
        } catch (Exception e) {
            // Expected: ansible-galaxy collection install fails on a nonexistent collection.
        }

        assertThat(runContext.metrics().stream().anyMatch(m -> m.getName().equals(AnsibleCLI.METRIC_CACHE_DOWNLOAD)), is(false));
        assertThat(runContext.metrics().stream().anyMatch(m -> m.getName().equals(AnsibleCLI.METRIC_CACHE_UPLOAD)), is(false));
    }

    @Test
    void run_failedRequirementsYmlInstallFollowedByValidRequirementsTxt_writesNoCache() throws Exception {
        AnsibleCLI execute = AnsibleCLI.builder()
            .id(IdUtils.create())
            .type(AnsibleCLI.class.getName())
            .docker(DockerOptions.builder().image(ANSIBLE_IMAGE).entryPoint(Collections.emptyList()).build())
            .inputFiles(
                Map.of(
                    "requirements.yml", """
                        collections:
                          - name: definitely_not_a_namespace.definitely_not_a_collection
                        """,
                    // comment-only: pip exits 0 without touching the network, so the step after the failed one
                    // always succeeds. The random id gives each run its own cache key: storage-local persists
                    // across runs, and a poisoned entry left by a regressed run would otherwise turn this into a hit.
                    "requirements.txt", "# no packages " + IdUtils.create() + "\n"
                )
            )
            .commands(Property.ofValue(List.of("true")))
            .build();

        RunContext runContext = TestsUtils.mockRunContext(runContextFactory, execute, Map.of());

        try {
            execute.run(runContext);
        } catch (Exception e) {
            // the main command does not depend on the failed install, only the cache outcome matters
        }

        // a successful pip step after the failed galaxy step must not reach the completion marker
        assertThat(runContext.metrics().stream().anyMatch(m -> m.getName().equals(AnsibleCLI.METRIC_CACHE_DOWNLOAD)), is(false));
        assertThat(runContext.metrics().stream().anyMatch(m -> m.getName().equals(AnsibleCLI.METRIC_CACHE_UPLOAD)), is(false));
    }
}
