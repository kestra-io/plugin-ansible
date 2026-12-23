package io.kestra.plugin.ansible.runner;

import java.io.FileNotFoundException;
import java.io.IOException;
import java.io.InputStream;
import java.net.URI;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.StandardCopyOption;
import java.nio.file.attribute.PosixFilePermission;
import java.nio.file.attribute.PosixFilePermissions;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.regex.Pattern;

import org.apache.commons.io.FileUtils;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.JsonNode;

import io.kestra.core.exceptions.IllegalVariableEvaluationException;
import io.kestra.core.models.annotations.Example;
import io.kestra.core.models.annotations.Plugin;
import io.kestra.core.models.annotations.PluginProperty;
import io.kestra.core.models.property.Property;
import io.kestra.core.models.property.URIFetcher;
import io.kestra.core.models.tasks.RunnableTask;
import io.kestra.core.models.tasks.RunnableTaskException;
import io.kestra.core.models.tasks.runners.TaskRunner;
import io.kestra.core.runners.DynamicTaskRunLog;
import io.kestra.core.runners.FilesService;
import io.kestra.core.runners.RunContext;
import io.kestra.core.serializers.JacksonMapper;
import io.kestra.core.utils.IdUtils;
import io.kestra.core.utils.NamespaceFilesUtils;
import io.kestra.plugin.ansible.DynamicTaskRunHelper;
import io.kestra.plugin.ansible.runner.models.Inventory;
import io.kestra.plugin.ansible.runner.models.LogsMode;
import io.kestra.plugin.ansible.runner.models.Project;
import io.kestra.plugin.ansible.runner.models.RunnerEnv;
import io.kestra.plugin.ansible.runner.models.RunnerSummary;
import io.kestra.plugin.ansible.runner.utils.ArchiveUtils;
import io.kestra.plugin.scripts.exec.AbstractExecScript;
import io.kestra.plugin.scripts.runner.docker.Docker;

import io.swagger.v3.oas.annotations.media.Schema;
import jakarta.validation.Valid;
import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import lombok.Builder;
import lombok.EqualsAndHashCode;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.ToString;
import lombok.experimental.SuperBuilder;

@SuperBuilder
@ToString
@EqualsAndHashCode
@Getter
@NoArgsConstructor
@Schema(
    title = "Execute Ansible playbooks using Ansible Runner",
    description = """
        Provides enterprise-grade Ansible orchestration with containerized Execution Environments, structured telemetry, and zero UI log bloat.
        The inherited `interpreter`, `warningOnStdErr`, `outputDirectory` and `runner` properties are accepted but ignored: commands always run with `/bin/bash -c`, stderr goes through the runner log consumer, no output directory is used and `taskRunner` is the only runner setting honored.
        The deprecated `docker` option (only present on Kestra 1.3.x) is ignored too: use `taskRunner` instead.
        """
)
@Plugin(
    examples = {
        @Example(
            title = "Execute an inline Ansible playbook and inventory with zero external dependencies.",
            full = true,
            code = """
                id: run_ansible_inline
                namespace: dev

                tasks:
                  - id: run_ansible
                    type: io.kestra.plugin.ansible.runner.AnsibleRunner
                    project:
                      content: |
                        - hosts: localhost
                          tasks:
                            - name: Ping host
                              ansible.builtin.ping:
                    inventory:
                      content: |
                        localhost ansible_connection=local
                    verbosity: 1
                """
        ),
        @Example(
            title = "Execute an Ansible playbook using Namespace Files for project and inventory with live log streaming and telemetry output.",
            full = true,
            code = """
                id: run_ansible_playbook
                namespace: dev

                tasks:
                  - id: run_ansible
                    type: io.kestra.plugin.ansible.runner.AnsibleRunner
                    containerImage: ghcr.io/ansible/community-ansible-dev-tools:v26.11.1
                    namespaceFiles:
                      enabled: true
                    project:
                      playbook: site.yml
                    inventory:
                      file: inventory/hosts.ini
                    streamLogs: true
                    outputLogFile: true
                    verbosity: 1
                """
        ),
        @Example(
            title = "Execute an Ansible playbook with external extra variables files (JSON/YAML) and inline overrides.",
            full = true,
            code = """
                id: run_ansible_extravars
                namespace: dev

                tasks:
                  - id: run_ansible
                    type: io.kestra.plugin.ansible.runner.AnsibleRunner
                    project:
                      content: |
                        - hosts: localhost
                          tasks:
                            - ansible.builtin.debug:
                                var: app
                    inventory:
                      content: |
                        localhost ansible_connection=local
                    runnerEnv:
                      extraVarsFiles:
                        - "company.network/vars/base.json"
                        - "vars/prod.yml"
                      extraVars:
                        app:
                          environment: production
                """
        ),
        @Example(
            title = "Execute an Ansible project from a custom folder in Namespace Files with vars folders and inventory.",
            full = true,
            code = """
                id: run_ansible_custom_folders
                namespace: company.team

                tasks:
                  - id: run_ansible
                    type: io.kestra.plugin.ansible.runner.AnsibleRunner
                    namespaceFiles:
                      enabled: true
                    project:
                      source: customer_project
                      playbook: playbook.yml
                    inventory:
                      file: inventory.ini
                """
        ),
        @Example(
            title = "Execute a playbook that reads Ansible Vault-encrypted variables, with the vault password from a Kestra secret.",
            full = true,
            code = """
                id: run_ansible_vault
                namespace: company.team

                tasks:
                  - id: run_ansible
                    type: io.kestra.plugin.ansible.runner.AnsibleRunner
                    namespaceFiles:
                      enabled: true
                    project:
                      playbook: site.yml
                    inventory:
                      file: inventory.ini
                    runnerEnv:
                      vaultPassword: "{{ secret('ANSIBLE_VAULT_PASSWORD') }}"
                """
        ),
        @Example(
            title = "Publish structured outputs from an Ansible playbook using `ansible.builtin.set_stats` and consume them in a downstream Kestra task.",
            full = true,
            code = """
                id: run_ansible_set_stats
                namespace: company.team

                tasks:
                  - id: run_ansible
                    type: io.kestra.plugin.ansible.runner.AnsibleRunner
                    project:
                      content: |
                        - hosts: localhost
                          gather_facts: false
                          tasks:
                            - name: Publish workflow artifacts
                              ansible.builtin.set_stats:
                                data:
                                  deployed_version: "2.4.1"
                                  host_count: 3
                                  endpoints:
                                    - "10.0.1.10"
                                    - "10.0.1.11"
                    inventory:
                      content: |
                        localhost ansible_connection=local

                  - id: use_artifacts
                    type: io.kestra.plugin.core.log.Log
                    message: "Deployed version {{ outputs.run_ansible.artifacts.deployed_version }} across {{ outputs.run_ansible.artifacts.host_count }} hosts"
                """
        )
    }
)
public class AnsibleRunner extends AbstractExecScript implements RunnableTask<AnsibleRunner.Output> {

    private static final int RUNNER_OUTPUT_TAIL_LINES = 20;
    private static final int RUNNER_OUTPUT_TAIL_BYTES = 64 * 1024;
    private static final String DEFAULT_CONTAINER_IMAGE = "ghcr.io/ansible/community-ansible-dev-tools:v26.11.1";
    private static final Pattern PKG_ALLOWLIST = Pattern.compile("^[a-zA-Z0-9_][a-zA-Z0-9_\\-\\.\\=\\>\\<\\~]*$");
    private static final Pattern WHITESPACE_PATTERN = Pattern.compile(".*\\s.*");
    private static final String DEFAULT_PLAYBOOK = "site.yml";
    private static final String VAULT_PASSWORD_PROMPT = "^Vault password:\\s*?$";
    private static final String VAULT_ID_PASSWORD_PROMPT_FORMAT = "^Vault password \\(%s\\):\\s*?$";
    // ansible-runner splits env/cmdline with shlex.split, so quotes or other shell characters would break the --vault-id argument.
    private static final Pattern VAULT_ID_LABEL = Pattern.compile("[A-Za-z0-9_][A-Za-z0-9_.-]*");
    private static final String VAULT_PASSWORD_FILE = "vault_password";
    // ansible-runner starts ansible-playbook in runner/project, so this path holds wherever the task runner mounts the working directory.
    private static final String VAULT_PASSWORD_FILE_ARG = "../env/%s".formatted(VAULT_PASSWORD_FILE);
    private static final String ANSIBLE_VAULT_HEADER = "$ANSIBLE_VAULT";
    // Ansible's YAML constructor registers both tags; "vault-encrypted" is the deprecated alias.
    private static final Set<String> VAULT_TAGS = Set.of("vault", "vault-encrypted");
    private static final long DEFAULT_MAX_OUTPUTS_SIZE = 10 * 1024 * 1024L; // 10MB
    private static final long DEFAULT_MAX_LOG_LINES = 10_000L;
    private static final int LOG_BATCH_SIZE = 100;
    private static final Set<String> LEGACY_ENV_KEYS = Set.of("envVars", "passwords", "sshKey", "extraVars", "extraVarsFiles", "vaultPassword", "vaultIds", "vaultPasswordFile");

    @Schema(
        title = "Execution Environment container image",
        description = """
            Defaults to `ghcr.io/ansible/community-ansible-dev-tools:v26.11.1`, a Fedora-based image that runs as root to allow package installation.
            The default image provides Python 3.14, ansible-core 2.22.0 and ansible-runner 2.4.3.
            Check playbooks and pinned dependencies for compatibility, or set a custom image with the required Ansible and Python versions.
            """
    )
    @Builder.Default
    @PluginProperty(group = "execution")
    private Property<String> containerImage = Property.ofValue(DEFAULT_CONTAINER_IMAGE);

    @Schema(
        title = "Task runner",
        description = "Runner implementation to execute the runner container; defaults to Docker."
    )
    @PluginProperty(group = "execution")
    @Builder.Default
    @Valid
    protected TaskRunner<?> taskRunner = Docker.instance();

    @Schema(
        title = "Fail fast on the first failing command",
        description = """
            If true, `set -e` is prepended to `beforeCommands`, so the first failing line stops the run.
            Defaults to false, so a failing `beforeCommands` line does not stop the run.
            """
    )
    @Builder.Default
    @PluginProperty(group = "execution")
    protected Property<Boolean> failFast = Property.ofValue(false);

    @Schema(
        title = "Auto-install Ansible Galaxy collections and roles",
        description = "If true, automatically runs ansible-galaxy install -r requirements.yml if present before executing the playbook."
    )
    @Builder.Default
    @PluginProperty(group = "advanced")
    private Property<Boolean> autoInstallGalaxyRequirements = Property.ofValue(true);

    @Schema(
        title = "Auto-install Python requirements",
        description = "If true, automatically runs pip install --no-cache-dir -r requirements.txt if present before executing the playbook."
    )
    @Builder.Default
    @PluginProperty(group = "advanced")
    private Property<Boolean> autoInstallPythonRequirements = Property.ofValue(true);

    @Schema(
        title = "Explicit Ansible Galaxy collections or roles to install",
        description = "List of collection or role specifiers passed to ansible-galaxy install before execution."
    )
    @PluginProperty(group = "advanced")
    private Property<List<String>> galaxyDependencies;

    @Schema(
        title = "Explicit Python packages to install",
        description = "List of pip package specifiers passed to pip install before execution."
    )
    @PluginProperty(group = "advanced")
    private Property<List<String>> pythonDependencies;

    @Schema(
        title = "Execution log verbosity mode",
        description = "Controls logging verbosity. SUMMARY streams task names, recap, and errors; FULL streams all stdout/stderr lines."
    )
    @Builder.Default
    @PluginProperty(group = "advanced")
    private Property<LogsMode> logsMode = Property.ofValue(LogsMode.FULL);

    @Schema(
        title = "Stream container logs to Kestra logger in real time",
        description = "Whether to stream container stdout and stderr to the live execution logger (default true)."
    )
    @Builder.Default
    @PluginProperty(group = "advanced")
    private Property<Boolean> streamLogs = Property.ofValue(true);

    @Schema(
        title = "Maximum number of log lines streamed to the Kestra UI",
        description = "Protects the Kestra UI and log repository on very large runs. Applies independently to live container " +
            "stdout/stderr streaming (batched into few log entries) and to per-task host result logs. " +
            "Once a limit is reached, up to 500 additional failure, unreachable, rescued/ignored or recap lines are still streamed, " +
            "and the complete stdout/stderr log is automatically stored in `outputLogFile`. Set to 0 for unlimited (not recommended for huge playbooks)."
    )
    @Builder.Default
    @PluginProperty(group = "advanced")
    private Property<@Min(0) Long> maxLogLines = Property.ofValue(DEFAULT_MAX_LOG_LINES);

    @Schema(
        title = "Whether to write the execution logs to a file in internal storage",
        description = "If true, stores the complete execution log as a file in Kestra storage and returns its URI."
    )
    @Builder.Default
    @PluginProperty(group = "advanced")
    private Property<Boolean> outputLogFile = Property.ofValue(false);

    @Schema(
        title = "Maximum allowed byte size for task outputs",
        description = "Guards against excessively large JSON telemetry exceeding the queue limit (default 10MB)."
    )
    @Builder.Default
    @PluginProperty(group = "advanced")
    private Property<@Min(0) Long> maxOutputsSize = Property.ofValue(DEFAULT_MAX_OUTPUTS_SIZE);

    @Schema(
        title = "Generate and upload consolidated results.json report",
        description = "Whether to parse telemetry into a single structured results.json uploaded to internal storage (default true). Set to false to omit resultsUri from outputs."
    )
    @Builder.Default
    @PluginProperty(group = "advanced")
    private Property<Boolean> saveResults = Property.ofValue(true);

    @Schema(
        title = "Package and upload raw runner artifacts directory as a zip archive",
        description = "Whether to package the full /runner/artifacts/<ident>/ folder into a .zip archive (default true). Set to false to omit artifactsUri from outputs."
    )
    @Builder.Default
    @PluginProperty(group = "advanced")
    private Property<Boolean> saveArtifacts = Property.ofValue(true);

    @Schema(
        title = "Include summary metrics and changed count in task outputs",
        description = "Whether to include summary metrics (ok, changed, failures, unreachable, skipped) and changed host count in outputs (default false). When false, outputs are kept minimal."
    )
    @Builder.Default
    @PluginProperty(group = "advanced")
    private Property<Boolean> outputSummary = Property.ofValue(false);

    @Schema(title = "Dry-run check mode (--check)")
    @Builder.Default
    @PluginProperty(group = "execution")
    private Property<Boolean> checkMode = Property.ofValue(false);

    @Schema(title = "Show line-by-line configuration diffs (--diff)")
    @Builder.Default
    @PluginProperty(group = "execution")
    private Property<Boolean> diff = Property.ofValue(false);

    @Schema(title = "Limit execution to specific hosts or groups (--limit)")
    @PluginProperty(group = "execution")
    private Property<String> limit;

    @Schema(title = "Tags to execute (--tags)")
    @PluginProperty(group = "execution")
    private Property<List<String>> tags;

    @Schema(title = "Tags to bypass (--skip-tags)")
    @PluginProperty(group = "execution")
    private Property<List<String>> skipTags;

    @Schema(title = "Verbosity level (0 to 4)")
    @Builder.Default
    @PluginProperty(group = "execution")
    private Property<@Min(0) @Max(4) Integer> verbosity = Property.ofValue(0);

    @Schema(title = "Number of parallel forks (default 5)")
    @Builder.Default
    @PluginProperty(group = "execution")
    private Property<@Min(1) Integer> forks = Property.ofValue(5);

    @Schema(
        title = "Project playbook configuration",
        description = """
            Configures the entrypoint playbook and optional source directory or archive.
            Workspace entries from `namespaceFiles` and `inputFiles` are staged into `runner/project/`
            (with `project.source` and `playbooks/` taking precedence over root files), and sibling directories are linked
            into the playbook's subdirectory when `project.playbook` points to a nested path.
            """,
        anyOf = { Project.class, String.class }
    )
    @Builder.Default
    private Project project = Project.builder()
        .playbook(Property.ofValue(DEFAULT_PLAYBOOK))
        .build();

    @Schema(
        title = "Inventory configuration or file path",
        anyOf = { Inventory.class, String.class }
    )
    private Inventory inventory;

    @Schema(
        title = "Environment and credentials configuration",
        description = """
            Ansible runner environment: env vars, passwords, SSH key and extra vars.
            Renamed from `env`, which is now the inherited map of container environment variables.
            """
    )
    @PluginProperty(group = "execution")
    private RunnerEnv runnerEnv;

    @Schema(title = "Execution timeout (maps to job_timeout)")
    private Property<Duration> timeout;

    @Schema(title = "Idle timeout (maps to idle_timeout)")
    private Property<Duration> idleTimeout;

    @Schema(title = "Auto-delete local artifact directory after archiving")
    @Builder.Default
    private Property<Boolean> autoCleanArtifacts = Property.ofValue(true);

    @Schema(title = "Fail task if return code is non-zero (default true)")
    @Builder.Default
    private Property<Boolean> failOnErrors = Property.ofValue(true);

    // `env` used to hold the runner options, now renamed `runnerEnv`; fail with a pointer instead of a Jackson error
    private void rejectLegacyEnv(RunContext runContext) throws Exception {
        var rawEnv = runContext.render(this.getEnv()).asMap(String.class, Object.class);
        if (rawEnv.keySet().stream().anyMatch(LEGACY_ENV_KEYS::contains)) {
            throw new IllegalArgumentException(
                "AnsibleRunner: 'env' is now a map of container environment variables and the nested options were renamed 'runnerEnv'; "
                    + "move envVars, passwords, sshKey, extraVars, extraVarsFiles, vaultIds, vaultPasswordFile and vaultPassword under 'runnerEnv'"
            );
        }
    }

    @Override
    public void kill() {
        if (this.taskRunner != null) {
            this.taskRunner.kill();
        }
    }

    @Override
    public Output run(RunContext runContext) throws Exception {
        rejectLegacyEnv(runContext);
        var workingDir = runContext.workingDir().path();
        AnsibleRunnerLogConsumer logConsumer = null;
        var logSpoolFile = Files.createTempFile("ansible-runner-log-tmp-", ".log");
        try {
            var runnerDir = workingDir.resolve("runner");
            var projectDir = runnerDir.resolve("project");
            var inventoryDir = runnerDir.resolve("inventory");
            var envDir = runnerDir.resolve("env");
            var artifactsBaseDir = runnerDir.resolve("artifacts");

            Files.createDirectories(projectDir);
            Files.createDirectories(inventoryDir);
            Files.createDirectories(envDir);
            Files.createDirectories(artifactsBaseDir);

            // Load namespace and input files into workingDir once before resolving the project and inventory.
            var commandsWrapper = this.commands(runContext);
            if (this.getNamespaceFiles() != null && !Boolean.FALSE.equals(runContext.render(this.getNamespaceFiles().getEnabled()).as(Boolean.class).orElse(true))) {
                NamespaceFilesUtils.loadNamespaceFiles(runContext, this.getNamespaceFiles());
            }
            if (this.getInputFiles() != null) {
                FilesService.inputFiles(runContext, this.taskRunner.additionalVars(runContext, commandsWrapper), this.getInputFiles());
            }

            var resolvedPlaybook = resolvePlaybook(runContext);
            resolveProjectSource(runContext, workingDir, projectDir, runnerDir, resolvedPlaybook);
            resolveInventory(runContext, workingDir, projectDir, inventoryDir);

            var rVaultPassword = renderVaultPassword(runContext);
            var rVaultIds = renderVaultIds(runContext);
            var rVaultPasswordFile = renderVaultPasswordFile(runContext, rVaultPassword);
            var vaultFilePassword = rVaultPasswordFile == null ? null : writeVaultPasswordFile(runContext, envDir, rVaultPasswordFile);
            var rPasswords = renderPasswords(runContext, rVaultPassword, rVaultIds);
            var mergedExtraVars = populateEnvDir(runContext, envDir, rPasswords, rVaultPassword != null, rVaultPasswordFile != null, rVaultIds);

            var ident = IdUtils.create();
            var rImage = runContext.render(this.containerImage).as(String.class).orElse(DEFAULT_CONTAINER_IMAGE);

            // Playbook-level failures (rc=2 failed hosts, rc=4 unreachable) must not make the task runner
            // throw before telemetry is parsed. If ansible-runner produced an rc artifact, exit 0 and let
            // failOnErrors decide; otherwise (runner never started) propagate the real exit code.
            // set +e: failFast's `set -e` must not exit before the rc handling below
            var runnerCommand = List.of(
                "set +e; ansible-runner run ./runner -p '" + resolvedPlaybook.replace("'", "'\\''") + "' --ident " + ident
                    + "; __rc=$?; if [ -f ./runner/artifacts/" + ident + "/rc ]; then if [ $__rc -eq 2 ] || [ $__rc -eq 4 ]; then exit 0; fi; fi; exit $__rc"
            );

            var rStreamLogs = runContext.render(this.streamLogs).as(Boolean.class).orElse(true);
            var rLogsMode = runContext.render(this.logsMode).as(LogsMode.class).orElse(LogsMode.FULL);
            var rOutputLogFile = runContext.render(this.outputLogFile).as(Boolean.class).orElse(false);
            var rMaxLogLines = runContext.render(this.maxLogLines).as(Long.class).orElse(DEFAULT_MAX_LOG_LINES);

            // Full raw output is always spooled to disk (never kept in memory) so it can be uploaded without loss.
            // It lives in the system temp directory outside the container working directory to prevent Docker volume mount collisions.
            try {
                Files.setPosixFilePermissions(logSpoolFile, PosixFilePermissions.fromString("rw-------"));
            } catch (UnsupportedOperationException ignored) {
                logSpoolFile.toFile().setReadable(true, true);
                logSpoolFile.toFile().setWritable(true, true);
            }

            var secretMasker = new SecretMasker();
            if (this.runnerEnv != null) {
                if (this.runnerEnv.getSshKey() != null) {
                    var rSshKey = runContext.render(this.runnerEnv.getSshKey()).as(String.class).orElse(null);
                    if (rSshKey != null && !rSshKey.isBlank()) {
                        secretMasker.add(rSshKey);
                    }
                }
                if (rPasswords != null && !rPasswords.isEmpty()) {
                    for (var val : rPasswords.values()) {
                        if (val != null && !val.isBlank()) {
                            secretMasker.add(val);
                        }
                    }
                }
                if (vaultFilePassword != null) {
                    secretMasker.add(vaultFilePassword);
                }
                if (mergedExtraVars != null && !mergedExtraVars.isEmpty()) {
                    secretMasker.addSensitiveValues(mergedExtraVars);
                }
                if (this.runnerEnv.getEnvVars() != null) {
                    var rEnvVars = runContext.render(this.runnerEnv.getEnvVars()).asMap(String.class, String.class);
                    secretMasker.addSensitiveValues(rEnvVars);
                }
            }
            if (this.getEnv() != null) {
                var rContainerEnv = runContext.render(this.getEnv()).asMap(String.class, String.class);
                secretMasker.addSensitiveValues(rContainerEnv);
            }

            logConsumer = new AnsibleRunnerLogConsumer(
                runContext,
                rStreamLogs,
                rLogsMode,
                logSpoolFile,
                rMaxLogLines,
                LOG_BATCH_SIZE,
                secretMasker
            );

            // commands() already sets env, taskRunner, timeout, targetOS and failFast, only real overrides follow
            commandsWrapper = commandsWrapper
                .withBeforeCommandsWithOptions(true)
                // the wrapper must keep this.taskRunner, not build a Docker runner from the deprecated docker option
                .withDockerOptions(null)
                .withLogConsumer(logConsumer)
                .withContainerImage(rImage)
                .withInterpreter(Property.ofValue(List.of("/bin/bash", "-c")))
                .withNamespaceFiles(null)
                .withInputFiles(null)
                .withEnableOutputDirectory(null)
                .withCommands(Property.ofValue(runnerCommand));

            var preCommands = buildPreCommands(runContext, workingDir);
            if (!preCommands.isEmpty()) {
                commandsWrapper = commandsWrapper.withBeforeCommands(Property.ofValue(preCommands));
            }

            var outputPatterns = new ArrayList<String>();
            if (this.getOutputFiles() != null) {
                var rOutputFiles = runContext.render(this.getOutputFiles()).asList(String.class);
                for (var pattern : rOutputFiles) {
                    outputPatterns.add(pattern);
                    if (!pattern.startsWith("/") && !pattern.startsWith("**/") && !pattern.startsWith("runner/")) {
                        outputPatterns.add("runner/project/" + pattern);
                        outputPatterns.add("runner/" + pattern);
                    }
                }
            }
            outputPatterns.add("runner/artifacts/" + ident + "/**");
            commandsWrapper = commandsWrapper.withOutputFiles(outputPatterns);

            var scriptOutput = commandsWrapper.run();
            var processExitCode = scriptOutput.getExitCode();
            var extractedOutputFiles = scriptOutput.getOutputFiles();

            var identArtifactsDir = artifactsBaseDir.resolve(ident);
            if (extractedOutputFiles != null) {
                var prefix = "runner/artifacts/" + ident + "/";
                for (var entry : extractedOutputFiles.entrySet()) {
                    if (entry.getKey().startsWith(prefix)) {
                        var target = workingDir.resolve(entry.getKey());
                        if (!Files.exists(target)) {
                            Files.createDirectories(target.getParent());
                            try (var is = runContext.storage().getFile(entry.getValue())) {
                                Files.copy(is, target, StandardCopyOption.REPLACE_EXISTING);
                            }
                        }
                    }
                }
            }

            var rSaveResults = runContext.render(this.saveResults).as(Boolean.class).orElse(true);
            var rSaveArtifacts = runContext.render(this.saveArtifacts).as(Boolean.class).orElse(true);
            var telemetry = parseTelemetry(
                runContext, identArtifactsDir, processExitCode, rLogsMode, rStreamLogs, rSaveArtifacts, rMaxLogLines, logConsumer, secretMasker
            );

            if (Files.exists(identArtifactsDir)) {
                secretMasker.maskTree(identArtifactsDir, runContext.logger());
            }

            URI resultsUri = null;
            if (rSaveResults && Files.exists(identArtifactsDir)) {
                var consolidatedResults = new LinkedHashMap<String, Object>();
                consolidatedResults.put("status", telemetry.status);
                consolidatedResults.put("rc", telemetry.rc);
                consolidatedResults.put("summary", telemetry.summary);
                consolidatedResults.put("stats", telemetry.stats);
                consolidatedResults.put("artifacts", telemetry.artifacts);
                consolidatedResults.put("failedHosts", telemetry.failedHosts);
                consolidatedResults.put("failedTasks", telemetry.failedTasks);

                var resultsFile = workingDir.resolve("results-" + ident + ".json");
                Files.writeString(
                    resultsFile,
                    JacksonMapper.ofJson().writerWithDefaultPrettyPrinter().writeValueAsString(consolidatedResults),
                    StandardCharsets.UTF_8
                );
                resultsUri = runContext.storage().putFile(resultsFile.toFile());
                Files.deleteIfExists(resultsFile);
            }

            var zipFile = workingDir.resolve("artifacts-" + ident + ".zip");
            URI artifactsUri = null;
            if (rSaveArtifacts && Files.exists(identArtifactsDir)) {
                ArchiveUtils.zipDirectory(identArtifactsDir, zipFile);
                artifactsUri = runContext.storage().putFile(zipFile.toFile());
            }

            if (logConsumer != null) {
                logConsumer.close();
            }
            URI logFileUri = null;
            if ((rOutputLogFile || logConsumer.wasTruncated()) && Files.exists(logSpoolFile)) {
                logFileUri = runContext.storage().putFile(logSpoolFile.toFile());
            }
            Files.deleteIfExists(logSpoolFile);

            var rAutoCleanArtifacts = runContext.render(this.autoCleanArtifacts).as(Boolean.class).orElse(true);
            if (rAutoCleanArtifacts) {
                FileUtils.deleteQuietly(artifactsBaseDir.toFile());
                Files.deleteIfExists(zipFile);
            }

            Map<String, URI> finalOutputFiles = null;
            if (this.getOutputFiles() != null && extractedOutputFiles != null && !extractedOutputFiles.isEmpty()) {
                finalOutputFiles = new HashMap<>();
                for (var entry : extractedOutputFiles.entrySet()) {
                    var key = entry.getKey();
                    if (key.startsWith("runner/artifacts/")) {
                        continue;
                    }
                    if (key.startsWith("runner/project/") && extractedOutputFiles.containsKey(key.substring("runner/project/".length()))) {
                        continue;
                    }
                    var value = extractedOutputFiles.getOrDefault("runner/project/%s".formatted(key), entry.getValue());
                    finalOutputFiles.put(key, value);
                }
                if (finalOutputFiles.isEmpty()) {
                    finalOutputFiles = null;
                }
            }

            var rOutputSummary = runContext.render(this.outputSummary).as(Boolean.class).orElse(false);

            var output = Output.builder()
                .resultsUri(resultsUri)
                .artifactsUri(artifactsUri)
                .outputLogFile(logFileUri)
                .outputFiles(finalOutputFiles)
                .status(telemetry.status)
                .rc(telemetry.rc)
                .failures(telemetry.summary.getFailures())
                .changed(rOutputSummary ? telemetry.summary.getChanged() : null)
                .failedHosts(telemetry.failedHosts)
                .stats(telemetry.stats)
                .artifacts(telemetry.artifacts)
                .summary(rOutputSummary ? telemetry.summary : null)
                .build();

            // Check output size against maxOutputsSize after storing results; truncate inline maps/lists to preserve URIs
            var rMaxOutputsSize = runContext.render(this.maxOutputsSize).as(Long.class).orElse(DEFAULT_MAX_OUTPUTS_SIZE);
            var outputBytes = JacksonMapper.ofJson().writeValueAsBytes(output);
            if (outputBytes.length > rMaxOutputsSize) {
                runContext.logger().warn(
                    "Ansible task output ({} bytes) exceeds configured maxOutputsSize of {} bytes. " +
                        "Truncating inline failedHosts and stats to fit limit and preserve resultsUri, artifactsUri, and outputLogFile. " +
                        "Complete details remain stored in {}",
                    outputBytes.length, rMaxOutputsSize, resultsUri
                );
                output = output.toBuilder()
                    .failedHosts(List.of())
                    .stats(Map.of())
                    .build();

                var reducedBytes = JacksonMapper.ofJson().writeValueAsBytes(output);
                if (reducedBytes.length > rMaxOutputsSize && output.getArtifacts() != null && !output.getArtifacts().isEmpty()) {
                    runContext.logger().warn(
                        "Ansible task output ({} bytes) still exceeds configured maxOutputsSize of {} bytes after truncating failedHosts and stats. " +
                            "Truncating inline artifacts (set_stats) to fit limit. Complete artifacts remain stored in {}",
                        reducedBytes.length, rMaxOutputsSize, resultsUri
                    );
                    output = output.toBuilder()
                        .artifacts(Map.of())
                        .build();
                }
            }

            var rFailOnErrors = runContext.render(this.failOnErrors).as(Boolean.class).orElse(true);
            if (rFailOnErrors && !"successful".equalsIgnoreCase(telemetry.status)) {
                try {
                    DynamicTaskRunHelper.emit(runContext, telemetry.tasks);
                } catch (Exception e) {
                    runContext.logger().warn("Unable to emit the per-task logs of the failed run: {}", e.getMessage());
                }
                runContext.logger().error("Ansible Runner failed. Results: {}, Artifacts: {}, Logs: {}", resultsUri, artifactsUri, logFileUri);
                throw new RunnableTaskException(
                    failureMessage(telemetry.status, telemetry.rc, telemetry.runnerOutputTail, telemetry.failedHosts),
                    null,
                    output
                );
            }

            DynamicTaskRunHelper.emit(runContext, telemetry.tasks);

            return output;
        } catch (Exception e) {
            try {
                Files.deleteIfExists(logSpoolFile);
            } catch (Exception ignored) {
            }
            throw e;
        } finally {
            if (logConsumer != null)
                logConsumer.close();
            FileUtils.deleteQuietly(workingDir.resolve("runner/env").toFile());
        }
    }

    private List<String> buildPreCommands(RunContext runContext, Path workingDir) throws IllegalVariableEvaluationException {
        var cmds = new ArrayList<String>();

        if (this.getBeforeCommands() != null) {
            cmds.addAll(runContext.render(this.getBeforeCommands()).asList(String.class));
        }

        var rAutoInstallGalaxy = runContext.render(this.autoInstallGalaxyRequirements).as(Boolean.class).orElse(true);
        var rGalaxyDeps = runContext.render(this.galaxyDependencies).asList(String.class);
        if (rAutoInstallGalaxy) {
            cmds.add(
                "if [ -f ./runner/project/requirements.yml ]; then ansible-galaxy install -r ./runner/project/requirements.yml; elif [ -f requirements.yml ]; then ansible-galaxy install -r requirements.yml; fi"
            );
        }
        if (!rGalaxyDeps.isEmpty()) {
            for (var dep : rGalaxyDeps) {
                if (!PKG_ALLOWLIST.matcher(dep).matches()) {
                    throw new IllegalArgumentException("Invalid galaxy dependency: " + dep + ". Must match " + PKG_ALLOWLIST.pattern());
                }
            }
            var quotedGalaxyDeps = rGalaxyDeps.stream().map(d -> "'" + d.replace("'", "'\\''") + "'").toList();
            cmds.add("ansible-galaxy collection install " + String.join(" ", quotedGalaxyDeps));
        }

        var rAutoInstallPython = runContext.render(this.autoInstallPythonRequirements).as(Boolean.class).orElse(true);
        var rPythonDeps = runContext.render(this.pythonDependencies).asList(String.class);
        if (rAutoInstallPython) {
            cmds.add(
                "if [ -f ./runner/project/requirements.txt ]; then pip install --no-cache-dir -r ./runner/project/requirements.txt; elif [ -f requirements.txt ]; then pip install --no-cache-dir -r requirements.txt; fi"
            );
        }
        if (!rPythonDeps.isEmpty()) {
            for (var dep : rPythonDeps) {
                if (!PKG_ALLOWLIST.matcher(dep).matches()) {
                    throw new IllegalArgumentException("Invalid python dependency: " + dep + ". Must match " + PKG_ALLOWLIST.pattern());
                }
            }
            var quotedPythonDeps = rPythonDeps.stream().map(d -> "'" + d.replace("'", "'\\''") + "'").toList();
            cmds.add("pip install --no-cache-dir " + String.join(" ", quotedPythonDeps));
        }

        return cmds;
    }

    private String resolvePlaybook(RunContext runContext) throws IllegalVariableEvaluationException {
        var rPlaybook = DEFAULT_PLAYBOOK;
        if (this.project != null && this.project.getPlaybook() != null) {
            rPlaybook = runContext.render(this.project.getPlaybook()).as(String.class).orElse(DEFAULT_PLAYBOOK);
        }
        return rPlaybook.startsWith("/") ? rPlaybook.substring(1) : rPlaybook;
    }

    private void resolveProjectSource(RunContext runContext, Path workingDir, Path projectDir, Path runnerDir, String playbookName)
        throws Exception {
        String rInlineContent = null;
        if (this.project != null) {
            if (this.project.getContent() != null) {
                rInlineContent = runContext.render(this.project.getContent()).as(String.class).orElse(null);
            } else if (this.project.getInline() != null) {
                rInlineContent = runContext.render(this.project.getInline()).as(String.class).orElse(null);
            }
        }

        var hasInlinePlaybook = false;
        if (rInlineContent != null && !rInlineContent.isBlank()) {
            writePlaybookContent(projectDir, playbookName, rInlineContent);
            hasInlinePlaybook = true;
        }

        String rSourceStr = null;
        if (!hasInlinePlaybook && this.project != null && this.project.getSource() != null) {
            rSourceStr = runContext.render(this.project.getSource()).as(String.class).orElse(null);
        }

        if (rSourceStr != null && !rSourceStr.isBlank()) {
            if (rSourceStr.contains("\n") || rSourceStr.trim().startsWith("---") || rSourceStr.trim().startsWith("- ") || rSourceStr.trim().startsWith("----")) {
                writePlaybookContent(projectDir, playbookName, rSourceStr);
            } else if (rSourceStr.startsWith("kestra://")) {
                var sourceUri = URI.create(rSourceStr);
                try (var is = runContext.storage().getFile(sourceUri)) {
                    if (rSourceStr.endsWith(".zip")) {
                        ArchiveUtils.unzip(is, projectDir);
                    } else if (rSourceStr.endsWith(".tar.gz") || rSourceStr.endsWith(".tgz")) {
                        ArchiveUtils.untarGz(is, projectDir);
                    } else {
                        var target = secureResolve(projectDir, playbookName);
                        Files.createDirectories(target.getParent());
                        Files.copy(is, target, StandardCopyOption.REPLACE_EXISTING);
                    }
                }
            } else if (rSourceStr.contains("://")) {
                throw new IllegalArgumentException(
                    "Unsupported URI scheme for project source: " + rSourceStr + ". Only kestra:// internal storage URIs or local workspace paths are supported."
                );
            } else {
                var relSource = rSourceStr.startsWith("/") ? rSourceStr.substring(1) : rSourceStr;
                var localSource = secureResolve(workingDir, relSource);
                if (Files.isDirectory(localSource)) {
                    FileUtils.copyDirectory(localSource.toFile(), projectDir.toFile());
                } else if (Files.isRegularFile(localSource)) {
                    if (relSource.endsWith(".zip")) {
                        try (var is = Files.newInputStream(localSource)) {
                            ArchiveUtils.unzip(is, projectDir);
                        }
                    } else if (relSource.endsWith(".tar.gz") || relSource.endsWith(".tgz")) {
                        try (var is = Files.newInputStream(localSource)) {
                            ArchiveUtils.untarGz(is, projectDir);
                        }
                    } else {
                        var target = secureResolve(projectDir, playbookName);
                        Files.createDirectories(target.getParent());
                        Files.copy(localSource, target, StandardCopyOption.REPLACE_EXISTING);
                    }
                } else {
                    throw new IllegalArgumentException("Project source not found: " + rSourceStr);
                }
            }
        }

        stageWorkspaceEntries(workingDir, projectDir, runnerDir, runContext);

        var targetPlaybook = secureResolve(projectDir, playbookName);
        if (!Files.exists(targetPlaybook) && !playbookName.contains("/")) {
            List<Path> candidates;
            try (var stream = Files.walk(workingDir, 4)) {
                candidates = stream
                    .filter(p -> Files.isRegularFile(p) && p.getFileName().toString().equals(playbookName))
                    .filter(p -> !p.startsWith(runnerDir))
                    .toList();
            }
            if (candidates.size() > 1) {
                var relCandidates = candidates.stream()
                    .map(p -> workingDir.relativize(p).toString().replace('\\', '/'))
                    .sorted()
                    .toList();
                throw new IllegalArgumentException(
                    "Playbook '%s' matches several files: %s, set project.playbook to one of them".formatted(
                        playbookName, String.join(", ", relCandidates)
                    )
                );
            } else if (candidates.size() == 1) {
                var found = candidates.getFirst();
                linkOrCopy(found, targetPlaybook, runContext);
                if (!found.getParent().equals(workingDir)) {
                    try (var siblings = Files.list(found.getParent())) {
                        for (var sibling : siblings.toList()) {
                            var dest = projectDir.resolve(sibling.getFileName());
                            if (!Files.exists(dest, LinkOption.NOFOLLOW_LINKS)) {
                                linkOrCopy(sibling, dest, runContext);
                            }
                        }
                    }
                }
            }
        }

        if (!Files.exists(targetPlaybook)) {
            throw new IllegalArgumentException("Playbook not found: " + playbookName);
        }

        if (!targetPlaybook.getParent().equals(projectDir)) {
            bridgePlaybookSubdirectory(projectDir, targetPlaybook.getParent(), runContext);
        }
    }

    private void stageWorkspaceEntries(Path workingDir, Path projectDir, Path runnerDir, RunContext runContext) throws IOException {
        var playbooksDir = workingDir.resolve("playbooks");
        if (Files.isDirectory(playbooksDir)) {
            try (var pbEntries = Files.list(playbooksDir)) {
                for (var entry : pbEntries.toList()) {
                    var dest = projectDir.resolve(entry.getFileName());
                    if (Files.isDirectory(entry) || !Files.exists(dest, LinkOption.NOFOLLOW_LINKS)) {
                        linkOrCopy(entry, dest, runContext);
                    }
                }
            } catch (Exception e) {
                runContext.logger().warn("Failed to link playbooks dir: {}", e.getMessage());
            }
        }

        try (var rootEntries = Files.list(workingDir)) {
            for (var entry : rootEntries.toList()) {
                if (entry.equals(runnerDir)) {
                    continue;
                }
                var dest = projectDir.resolve(entry.getFileName());
                if (Files.isDirectory(entry) || !Files.exists(dest, LinkOption.NOFOLLOW_LINKS)) {
                    linkOrCopy(entry, dest, runContext);
                }
            }
        }
    }

    private void bridgePlaybookSubdirectory(Path projectDir, Path playbookDir, RunContext runContext) throws IOException {
        try (var siblings = Files.list(projectDir)) {
            for (var sibling : siblings.toList()) {
                if (playbookDir.startsWith(sibling)) {
                    continue;
                }
                if (Files.isDirectory(sibling) || sibling.getFileName().toString().equals("ansible.cfg")) {
                    var linkPath = playbookDir.resolve(sibling.getFileName());
                    if (Files.isDirectory(sibling) || !Files.exists(linkPath, LinkOption.NOFOLLOW_LINKS)) {
                        linkOrCopy(sibling, linkPath, runContext);
                    }
                }
            }
        }
    }

    private void linkOrCopy(Path src, Path dest, RunContext runContext) throws IOException {
        if (Files.isDirectory(src)) {
            try (var stream = Files.walk(src)) {
                for (var sourcePath : stream.toList()) {
                    var targetPath = dest.resolve(src.relativize(sourcePath));
                    if (Files.isDirectory(sourcePath)) {
                        Files.createDirectories(targetPath);
                    } else if (!Files.exists(targetPath, LinkOption.NOFOLLOW_LINKS)) {
                        linkOrCopyFile(sourcePath, targetPath, runContext);
                    }
                }
            }
        } else {
            linkOrCopyFile(src, dest, runContext);
        }
    }

    private void linkOrCopyFile(Path srcFile, Path destFile, RunContext runContext) throws IOException {
        Files.createDirectories(destFile.getParent());
        try {
            var realSrc = Files.isSymbolicLink(srcFile)
                ? srcFile.getParent().resolve(Files.readSymbolicLink(srcFile)).normalize()
                : srcFile.normalize();
            var relTarget = destFile.getParent().normalize().relativize(realSrc);
            Files.deleteIfExists(destFile);
            Files.createSymbolicLink(destFile, relTarget);
        } catch (UnsupportedOperationException | IOException e) {
            runContext.logger().warn("Unable to create symbolic link from '{}' to '{}', falling back to copy: {}", destFile, srcFile, e.getMessage());
            Files.copy(srcFile, destFile, StandardCopyOption.REPLACE_EXISTING);
        }
    }

    private void writePlaybookContent(Path projectDir, String playbookName, String content) throws IOException {
        var sanitized = content.trim();
        if (sanitized.startsWith("{") && sanitized.endsWith("}")) {
            try {
                var map = JacksonMapper.ofJson().readValue(
                    sanitized,
                    new TypeReference<Map<String, Object>>() {
                    }
                );
                if (!map.isEmpty() && map.keySet().stream().anyMatch(k -> k.endsWith(".yml") || k.endsWith(".yaml") || k.contains("/"))) {
                    for (var entry : map.entrySet()) {
                        var target = secureResolve(projectDir, entry.getKey());
                        Files.createDirectories(target.getParent());
                        var fileVal = entry.getValue() != null ? entry.getValue().toString() : "";
                        writePlaybookContent(target.getParent(), target.getFileName().toString(), fileVal);
                    }
                    return;
                }
            } catch (JsonProcessingException ignored) {
            }
        }
        if (sanitized.startsWith("----")) {
            sanitized = sanitized.replaceFirst("^----+(\\r?\\n)", "---$1");
            if (sanitized.startsWith("----")) {
                sanitized = sanitized.replaceFirst("^----+", "---");
            }
        }
        var targetFile = secureResolve(projectDir, playbookName);
        Files.createDirectories(targetFile.getParent());
        Files.writeString(targetFile, "%s\n".formatted(sanitized), StandardCharsets.UTF_8);
    }

    private void resolveInventory(RunContext runContext, Path workingDir, Path projectDir, Path inventoryDir) throws Exception {
        String rInvContent = null;
        if (this.inventory != null) {
            if (this.inventory.getContent() != null) {
                rInvContent = runContext.render(this.inventory.getContent()).as(String.class).orElse(null);
            } else if (this.inventory.getInline() != null) {
                rInvContent = runContext.render(this.inventory.getInline()).as(String.class).orElse(null);
            }
        }

        if (rInvContent != null && !rInvContent.isBlank()) {
            Files.writeString(inventoryDir.resolve("hosts"), rInvContent.trim() + "\n", StandardCharsets.UTF_8);
            return;
        }

        if (this.inventory != null && this.inventory.getHosts() != null) {
            var rHosts = runContext.render(this.inventory.getHosts()).asMap(String.class, Object.class);
            if (!rHosts.isEmpty()) {
                var jsonInventory = new HashMap<String, Object>();
                var allGroup = new HashMap<String, Object>();
                allGroup.put("hosts", new ArrayList<>(rHosts.keySet()));
                jsonInventory.put("all", allGroup);
                var meta = new HashMap<String, Object>();
                meta.put("hostvars", rHosts);
                jsonInventory.put("_meta", meta);
                Files.writeString(inventoryDir.resolve("hosts.json"), JacksonMapper.ofJson().writeValueAsString(jsonInventory), StandardCharsets.UTF_8);
                return;
            }
        }

        if (this.inventory != null && this.inventory.getGroups() != null) {
            var rGroups = runContext.render(this.inventory.getGroups()).asMap(String.class, Object.class);
            if (!rGroups.isEmpty()) {
                Files.writeString(inventoryDir.resolve("hosts.json"), JacksonMapper.ofJson().writeValueAsString(rGroups), StandardCharsets.UTF_8);
                return;
            }
        }

        if (this.inventory != null && this.inventory.getScript() != null) {
            var rScriptStr = runContext.render(this.inventory.getScript()).as(String.class).orElse(null);
            if (rScriptStr != null && !rScriptStr.isBlank()) {
                var scriptTarget = inventoryDir.resolve("hosts");
                var relScript = rScriptStr.startsWith("/") ? rScriptStr.substring(1) : rScriptStr;
                var localScript = secureResolve(workingDir, relScript);
                var projectScript = secureResolve(projectDir, relScript);
                if (Files.isRegularFile(localScript)) {
                    Files.copy(localScript, scriptTarget, StandardCopyOption.REPLACE_EXISTING);
                } else if (Files.isRegularFile(projectScript)) {
                    Files.copy(projectScript, scriptTarget, StandardCopyOption.REPLACE_EXISTING);
                } else {
                    Files.writeString(scriptTarget, rScriptStr.trim() + "\n", StandardCharsets.UTF_8);
                }
                makeExecutable(scriptTarget);
                return;
            }
        }

        if (this.inventory != null && this.inventory.getSources() != null) {
            var rSources = runContext.render(this.inventory.getSources()).asList(String.class);
            if (!rSources.isEmpty()) {
                for (var src : rSources) {
                    if (src.startsWith("kestra://")) {
                        var uri = URI.create(src);
                        var path = uri.getPath();
                        var fileName = path != null ? Paths.get(path).getFileName().toString() : "inventory";
                        var target = secureResolve(inventoryDir, fileName);
                        try (var is = runContext.storage().getFile(uri)) {
                            Files.copy(is, target, StandardCopyOption.REPLACE_EXISTING);
                        }
                    } else if (src.contains("://")) {
                        throw new IllegalArgumentException(
                            "Unsupported URI scheme for inventory source: " + src + ". Only kestra:// internal storage URIs or local workspace paths are supported."
                        );
                    } else {
                        var relSrc = src.startsWith("/") ? src.substring(1) : src;
                        var localSrc = secureResolve(workingDir, relSrc);
                        var projectSrc = secureResolve(projectDir, relSrc);
                        var resolvedSrc = Files.exists(localSrc) ? localSrc : projectSrc;
                        if (Files.isDirectory(resolvedSrc)) {
                            FileUtils.copyDirectory(resolvedSrc.toFile(), inventoryDir.toFile());
                        } else if (Files.isRegularFile(resolvedSrc)) {
                            Files.copy(resolvedSrc, secureResolve(inventoryDir, resolvedSrc.getFileName().toString()), StandardCopyOption.REPLACE_EXISTING);
                        } else {
                            throw new IllegalArgumentException("Inventory source not found: " + src);
                        }
                    }
                }
                return;
            }
        }

        String rInvFile = null;
        if (this.inventory != null && this.inventory.getFile() != null) {
            rInvFile = runContext.render(this.inventory.getFile()).as(String.class).orElse(null);
        }

        if (rInvFile != null && !rInvFile.isBlank()) {
            if (URIFetcher.supports(rInvFile)) {
                try (var is = URIFetcher.of(rInvFile).fetch(runContext)) {
                    Files.copy(is, inventoryDir.resolve("hosts"), StandardCopyOption.REPLACE_EXISTING);
                } catch (FileNotFoundException e) {
                    throw new IllegalArgumentException(
                        "Inventory file %s was not found. Upload it or fix the path.".formatted(rInvFile),
                        e
                    );
                }
            } else if (rInvFile.contains("://")) {
                throw new IllegalArgumentException(
                    "Unsupported URI scheme for inventory file: %s. Supported schemes are kestra://, nsfile://, file://, or local workspace paths."
                        .formatted(rInvFile)
                );
            } else {
                var relInv = rInvFile.startsWith("/") ? rInvFile.substring(1) : rInvFile;
                for (var baseDir : List.of(workingDir, projectDir)) {
                    var directInv = secureResolve(baseDir, relInv);
                    if (Files.isDirectory(directInv)) {
                        FileUtils.copyDirectory(directInv.toFile(), inventoryDir.toFile());
                        return;
                    }
                    for (var candidate : List.of(directInv, secureResolve(baseDir.resolve("inventory"), relInv), secureResolve(baseDir.resolve("inventories"), relInv))) {
                        if (Files.isRegularFile(candidate)) {
                            Files.copy(candidate, inventoryDir.resolve("hosts"), StandardCopyOption.REPLACE_EXISTING);
                            return;
                        }
                    }
                }
                if (rInvFile.contains("\n") || rInvFile.contains("[") || rInvFile.contains(",")) {
                    Files.writeString(inventoryDir.resolve("hosts"), rInvFile.trim() + "\n", StandardCharsets.UTF_8);
                    return;
                }
                throw new IllegalArgumentException("Inventory file %s was not found in the working or project directory. Upload it or fix the path.".formatted(rInvFile));
            }
            return;
        }

        for (var baseDir : List.of(workingDir, projectDir)) {
            for (var folderName : List.of("inventory", "inventories")) {
                var folder = baseDir.resolve(folderName);
                if (Files.isDirectory(folder)) {
                    try {
                        FileUtils.copyDirectory(folder.toFile(), inventoryDir.toFile());
                        try (var invStream = Files.list(inventoryDir)) {
                            if (invStream.findAny().isPresent()) {
                                runContext.logger().info("Using auto-detected inventory directory: {}", folder);
                                return;
                            }
                        }
                    } catch (Exception e) {
                        runContext.logger().warn("Failed to auto-detect inventory directory: {}", e.getMessage());
                    }
                }
            }
        }

        var candidateInvs = List.of(
            "inventory/hosts.ini", "inventory/hosts", "inventory/hosts.yml", "inventory/hosts.yaml",
            "hosts.ini", "hosts", "hosts.yml", "hosts.yaml", "inventory.ini"
        );
        for (var baseDir : List.of(workingDir, projectDir)) {
            for (var cand : candidateInvs) {
                var candPath = secureResolve(baseDir, cand);
                if (Files.isRegularFile(candPath)) {
                    Files.copy(candPath, inventoryDir.resolve("hosts"), StandardCopyOption.REPLACE_EXISTING);
                    return;
                }
            }
        }
    }

    private void makeExecutable(Path path) {
        try {
            var perms = Files.getPosixFilePermissions(path);
            perms.add(PosixFilePermission.OWNER_EXECUTE);
            perms.add(PosixFilePermission.GROUP_EXECUTE);
            perms.add(PosixFilePermission.OTHERS_EXECUTE);
            Files.setPosixFilePermissions(path, perms);
        } catch (UnsupportedOperationException e) {
            path.toFile().setExecutable(true, false);
        } catch (IOException ignored) {
        }
    }

    private Map<String, String> renderPasswords(RunContext runContext, String rVaultPassword, Map<String, String> rVaultIds) throws IllegalVariableEvaluationException {
        // ansible-runner answers with the first matching pattern, so the exact vault prompts go before the user's patterns.
        var rPasswords = new LinkedHashMap<String, String>();
        if (rVaultPassword != null) {
            rPasswords.put(VAULT_PASSWORD_PROMPT, rVaultPassword);
        }
        for (var entry : rVaultIds.entrySet()) {
            rPasswords.put(vaultIdPasswordPrompt(entry.getKey()), entry.getValue());
        }
        if (this.runnerEnv != null && this.runnerEnv.getPasswords() != null) {
            var rConfigured = runContext.render(this.runnerEnv.getPasswords()).asMap(String.class, String.class);
            if (rConfigured != null) {
                rConfigured.forEach(rPasswords::putIfAbsent);
            }
        }
        for (var entry : rPasswords.entrySet()) {
            // ansible-runner never answers a prompt whose password is null, and the run hangs.
            if (entry.getValue() == null) {
                throw new IllegalArgumentException(
                    "runnerEnv.passwords['%s'] rendered to null. Set a password for this prompt or remove it.".formatted(entry.getKey())
                );
            }
        }
        return rPasswords;
    }

    private String renderVaultPassword(RunContext runContext) throws IllegalVariableEvaluationException {
        if (this.runnerEnv == null || this.runnerEnv.getVaultPassword() == null) {
            return null;
        }
        var rVaultPassword = runContext.render(this.runnerEnv.getVaultPassword()).as(String.class).orElse(null);
        if (rVaultPassword == null || rVaultPassword.isBlank()) {
            throw new IllegalArgumentException(
                "runnerEnv.vaultPassword rendered to an empty value. Check that the secret it references exists and is not empty, or remove vaultPassword."
            );
        }
        return rVaultPassword;
    }

    private String renderVaultPasswordFile(RunContext runContext, String rVaultPassword) throws IllegalVariableEvaluationException {
        if (this.runnerEnv == null || this.runnerEnv.getVaultPasswordFile() == null) {
            return null;
        }
        var rVaultPasswordFile = runContext.render(this.runnerEnv.getVaultPasswordFile()).as(String.class).orElse(null);
        if (rVaultPasswordFile == null || rVaultPasswordFile.isBlank()) {
            throw new IllegalArgumentException(
                "runnerEnv.vaultPasswordFile rendered to an empty value. Set it to a working directory path, nsfile:// or kestra:// URI, or remove it."
            );
        }
        if (rVaultPassword != null) {
            throw new IllegalArgumentException(
                "Set either runnerEnv.vaultPassword or runnerEnv.vaultPasswordFile, not both: Ansible rejects --ask-vault-pass together with --vault-password-file."
            );
        }
        return rVaultPasswordFile.trim();
    }

    // Returns the password to mask, or null for a vault client script, whose output is only known inside the container.
    private String writeVaultPasswordFile(RunContext runContext, Path envDir, String rVaultPasswordFile) throws Exception {
        try (var is = resolveFileInputStream(runContext, rVaultPasswordFile, "vaultPasswordFile")) {
            var content = is.readAllBytes();
            var text = new String(content, StandardCharsets.UTF_8);
            var isScript = text.startsWith("#!");
            // Ansible strips the content of a plain password file before using it.
            var password = isScript ? null : text.strip();
            if (password != null && password.isEmpty()) {
                throw new IllegalArgumentException(
                    "runnerEnv.vaultPasswordFile '%s' is empty. Put the vault password in the file, or a vault client script starting with '#!'.".formatted(rVaultPasswordFile)
                );
            }

            var path = envDir.resolve(VAULT_PASSWORD_FILE);
            Files.write(path, content);
            // Ansible runs the file when it is executable and reads it when it is not, so the bit decides how it is used.
            try {
                Files.setPosixFilePermissions(path, PosixFilePermissions.fromString(isScript ? "rwx------" : "rw-------"));
            } catch (UnsupportedOperationException ignored) {
                path.toFile().setReadable(true, true);
                path.toFile().setWritable(true, true);
                path.toFile().setExecutable(isScript, true);
            }
            return password;
        }
    }

    private TreeMap<String, String> renderVaultIds(RunContext runContext) throws IllegalVariableEvaluationException {
        var rVaultIds = new TreeMap<String, String>();
        if (this.runnerEnv == null || this.runnerEnv.getVaultIds() == null) {
            return rVaultIds;
        }
        var rConfigured = runContext.render(this.runnerEnv.getVaultIds()).asMap(String.class, String.class);
        if (rConfigured == null) {
            return rVaultIds;
        }
        for (var entry : rConfigured.entrySet()) {
            var rLabel = entry.getKey();
            validateVaultIdLabel(rLabel);
            var rPassword = entry.getValue();
            if (rPassword == null || rPassword.isBlank()) {
                throw new IllegalArgumentException(
                    "runnerEnv.vaultIds['%s'] rendered to an empty value. Check that the secret it references exists and is not empty, or remove that vault ID.".formatted(rLabel)
                );
            }
            rVaultIds.put(rLabel, rPassword);
        }
        return rVaultIds;
    }

    private void validateVaultIdLabel(String rLabel) {
        if (!VAULT_ID_LABEL.matcher(rLabel).matches()) {
            throw new IllegalArgumentException(
                "runnerEnv.vaultIds label '%s' is invalid: use letters, digits, '_', '.' or '-', starting with a letter, digit or '_'.".formatted(rLabel)
            );
        }
    }

    private String vaultIdPasswordPrompt(String rLabel) {
        // VAULT_ID_LABEL leaves '.' as the only regex metacharacter, and Python's re has no \Q...\E.
        return VAULT_ID_PASSWORD_PROMPT_FORMAT.formatted(rLabel.replace(".", "\\."));
    }

    private Map<String, Object> populateEnvDir(RunContext runContext, Path envDir, Map<String, String> rPasswords, boolean askVaultPass, boolean useVaultPasswordFile,
        Map<String, String> rVaultIds) throws Exception {
        var cmdArgs = new ArrayList<String>();
        if (askVaultPass) {
            cmdArgs.add("--ask-vault-pass");
        }
        if (useVaultPasswordFile) {
            cmdArgs.add("--vault-password-file");
            cmdArgs.add(VAULT_PASSWORD_FILE_ARG);
        }
        for (var label : rVaultIds.keySet()) {
            cmdArgs.add("--vault-id");
            cmdArgs.add("%s@prompt".formatted(label));
        }
        if (Boolean.TRUE.equals(runContext.render(this.checkMode).as(Boolean.class).orElse(false))) {
            cmdArgs.add("--check");
        }
        if (Boolean.TRUE.equals(runContext.render(this.diff).as(Boolean.class).orElse(false))) {
            cmdArgs.add("--diff");
        }
        var rLimit = runContext.render(this.limit).as(String.class).orElse(null);
        if (rLimit != null && !rLimit.isBlank()) {
            validateCmdlineArg(rLimit);
            cmdArgs.add("--limit");
            cmdArgs.add(rLimit);
        }
        var rTags = runContext.render(this.tags).asList(String.class);
        if (!rTags.isEmpty()) {
            for (var t : rTags)
                validateCmdlineArg(t);
            cmdArgs.add("--tags");
            cmdArgs.add(String.join(",", rTags));
        }
        var rSkipTags = runContext.render(this.skipTags).asList(String.class);
        if (!rSkipTags.isEmpty()) {
            for (var t : rSkipTags)
                validateCmdlineArg(t);
            cmdArgs.add("--skip-tags");
            cmdArgs.add(String.join(",", rSkipTags));
        }
        var rForks = runContext.render(this.forks).as(Integer.class).orElse(5);
        if (rForks != null) {
            if (rForks < 1) {
                throw new IllegalArgumentException("forks must be greater than or equal to 1");
            }
            cmdArgs.add("-f");
            cmdArgs.add(String.valueOf(rForks));
        }
        var rVerbosity = runContext.render(this.verbosity).as(Integer.class).orElse(0);
        if (rVerbosity != null) {
            if (rVerbosity < 0 || rVerbosity > 4) {
                throw new IllegalArgumentException("verbosity must be between 0 and 4");
            }
            if (rVerbosity > 0) {
                cmdArgs.add("-" + "v".repeat(rVerbosity));
            }
        }
        if (!cmdArgs.isEmpty()) {
            Files.writeString(envDir.resolve("cmdline"), String.join(" ", cmdArgs) + "\n", StandardCharsets.UTF_8);
        }

        var mergedExtraVars = new HashMap<String, Object>();
        if (this.runnerEnv != null) {
            if (this.runnerEnv.getExtraVarsFiles() != null) {
                var rExtraVarsFiles = runContext.render(this.runnerEnv.getExtraVarsFiles()).asList(String.class);
                if (rExtraVarsFiles != null && !rExtraVarsFiles.isEmpty()) {
                    for (var fileRef : rExtraVarsFiles) {
                        if (fileRef != null && !fileRef.isBlank()) {
                            var fileVars = loadExtraVarsFile(runContext, fileRef.trim());
                            if (fileVars != null && !fileVars.isEmpty()) {
                                deepMerge(mergedExtraVars, fileVars);
                            }
                        }
                    }
                }
            }
            if (this.runnerEnv.getExtraVars() != null) {
                var rExtraVarsMap = runContext.render(this.runnerEnv.getExtraVars()).asMap(String.class, Object.class);
                if (rExtraVarsMap != null && !rExtraVarsMap.isEmpty()) {
                    deepMerge(mergedExtraVars, rExtraVarsMap);
                }
            }
        }
        if (!mergedExtraVars.isEmpty()) {
            Files.writeString(envDir.resolve("extravars"), JacksonMapper.ofJson().writeValueAsString(mergedExtraVars), StandardCharsets.UTF_8);
        }

        if (this.runnerEnv != null && this.runnerEnv.getEnvVars() != null) {
            var rEnvVarsMap = runContext.render(this.runnerEnv.getEnvVars()).asMap(String.class, String.class);
            if (rEnvVarsMap != null && !rEnvVarsMap.isEmpty()) {
                Files.writeString(envDir.resolve("envvars"), JacksonMapper.ofJson().writeValueAsString(rEnvVarsMap), StandardCharsets.UTF_8);
            }
        }

        if (rPasswords != null && !rPasswords.isEmpty()) {
            Files.writeString(envDir.resolve("passwords"), JacksonMapper.ofJson().writeValueAsString(rPasswords), StandardCharsets.UTF_8);
        }

        // Written with secure 0600 POSIX permissions to protect private key
        String rSshKeyValue = null;
        if (this.runnerEnv != null && this.runnerEnv.getSshKey() != null) {
            rSshKeyValue = runContext.render(this.runnerEnv.getSshKey()).as(String.class).orElse(null);
        }

        if (rSshKeyValue != null && !rSshKeyValue.isBlank()) {
            var sshKeyPath = envDir.resolve("ssh_key");
            Files.writeString(sshKeyPath, rSshKeyValue.trim() + "\n", StandardCharsets.UTF_8);
            try {
                Files.setPosixFilePermissions(sshKeyPath, PosixFilePermissions.fromString("rw-------"));
            } catch (UnsupportedOperationException ignored) {
                sshKeyPath.toFile().setReadable(true, true);
                sshKeyPath.toFile().setWritable(true, true);
                sshKeyPath.toFile().setExecutable(false, false);
            }
        }

        var settings = new HashMap<String, Object>();
        if (this.timeout != null) {
            var rDuration = runContext.render(this.timeout).as(Duration.class).orElse(null);
            if (rDuration != null) {
                settings.put("job_timeout", rDuration.toSeconds());
            }
        }
        if (this.idleTimeout != null) {
            var rDuration = runContext.render(this.idleTimeout).as(Duration.class).orElse(null);
            if (rDuration != null) {
                settings.put("idle_timeout", rDuration.toSeconds());
            }
        }
        if (!settings.isEmpty()) {
            Files.writeString(envDir.resolve("settings"), JacksonMapper.ofJson().writeValueAsString(settings), StandardCharsets.UTF_8);
        }
        return mergedExtraVars;
    }

    private Map<String, Object> loadExtraVarsFile(RunContext runContext, String fileRef) throws Exception {
        try (var is = resolveFileInputStream(runContext, fileRef, "extraVarsFile")) {
            return parseExtraVarsContent(fileRef, is);
        }
    }

    private InputStream resolveFileInputStream(RunContext runContext, String fileRef, String propertyName) throws Exception {
        if (fileRef.startsWith("kestra://")) {
            return runContext.storage().getFile(URI.create(fileRef));
        }

        if (fileRef.startsWith("nsfile://")) {
            var uri = URI.create(fileRef);
            var host = uri.getHost();
            var rawPath = uri.getPath();
            var cleanPath = (rawPath != null && rawPath.startsWith("/")) ? rawPath.substring(1) : (rawPath != null ? rawPath : "");
            if (cleanPath.isBlank()) {
                throw new FileNotFoundException("Invalid nsfile URI: missing path in '" + fileRef + "'");
            }
            var normalizedPath = Path.of(cleanPath).normalize();
            if (normalizedPath.startsWith("..") || cleanPath.contains("..")) {
                throw new IllegalArgumentException("Path traversal blocked in namespace file URI: '" + fileRef + "' escapes the namespace root.");
            }
            if (host != null && !host.isBlank()) {
                return runContext.storage().namespace(host).getFileContent(normalizedPath);
            } else {
                return runContext.storage().namespace().getFileContent(normalizedPath);
            }
        }

        // Block relative path traversal attempts
        if (Path.of(fileRef).normalize().startsWith("..") || fileRef.contains("..")) {
            throw new IllegalArgumentException("Path traversal blocked: '" + fileRef + "' escapes the base directory.");
        }

        // 1. Check relative or absolute path in workingDir
        var workingDir = runContext.workingDir().path();
        var localPath = resolveWithin(workingDir, fileRef);
        if (localPath != null && Files.isRegularFile(localPath)) {
            return Files.newInputStream(localPath);
        }

        // 2. Check in runner/project directory
        var projectPath = resolveWithin(workingDir.resolve("runner/project"), fileRef);
        if (projectPath != null && Files.isRegularFile(projectPath)) {
            return Files.newInputStream(projectPath);
        }

        var suppressedExceptions = new ArrayList<Throwable>();

        // 3. Check namespace shorthand (e.g. "company.network/extra.json")
        if (fileRef.contains("/")) {
            var firstSlash = fileRef.indexOf('/');
            var namespace = fileRef.substring(0, firstSlash);
            var relativePath = fileRef.substring(firstSlash + 1);
            var normalizedRel = Path.of(relativePath).normalize();
            if (normalizedRel.startsWith("..") || relativePath.contains("..")) {
                throw new IllegalArgumentException("Path traversal blocked in namespace path: '" + fileRef + "' escapes the namespace root.");
            }
            try {
                var is = runContext.storage().namespace(namespace).getFileContent(normalizedRel);
                if (is != null) {
                    return is;
                }
            } catch (FileNotFoundException | NoSuchFileException e) {
                runContext.logger().debug("File '{}' not found in namespace '{}'", relativePath, namespace);
            } catch (Exception e) {
                runContext.logger().debug("Failed to query namespace file '{}/{}': {}", namespace, relativePath, e.getMessage());
                suppressedExceptions.add(e);
            }
        }

        // 4. Check current namespace shorthand (e.g. "extra.json")
        var normalizedCurrent = Path.of(fileRef).normalize();
        if (normalizedCurrent.startsWith("..") || fileRef.contains("..")) {
            throw new IllegalArgumentException("Path traversal blocked in namespace path: '" + fileRef + "' escapes the namespace root.");
        }
        try {
            var is = runContext.storage().namespace().getFileContent(normalizedCurrent);
            if (is != null) {
                return is;
            }
        } catch (FileNotFoundException | NoSuchFileException e) {
            runContext.logger().debug("File '{}' not found in current namespace", fileRef);
        } catch (Exception e) {
            runContext.logger().debug("Failed to query file '{}' in current namespace: {}", fileRef, e.getMessage());
            suppressedExceptions.add(e);
        }

        var fnf = new FileNotFoundException(
            "Could not resolve %s '%s'. Checked working directory, project directory, namespace files, and internal storage.".formatted(propertyName, fileRef)
        );
        for (var suppressed : suppressedExceptions) {
            fnf.addSuppressed(suppressed);
        }
        throw fnf;
    }

    private static Path resolveWithin(Path base, String fileRef) {
        var normalizedBase = base.toAbsolutePath().normalize();
        var resolved = normalizedBase.resolve(fileRef).normalize();
        if (!resolved.startsWith(normalizedBase)) {
            return null;
        }
        if (!Files.exists(resolved)) {
            return resolved;
        }
        // reject symlinks pointing outside the base folder
        try {
            return resolved.toRealPath().startsWith(normalizedBase.toRealPath()) ? resolved : null;
        } catch (IOException e) {
            return null;
        }
    }

    private Map<String, Object> parseExtraVarsContent(String filename, InputStream is) throws IOException {
        var content = new String(is.readAllBytes(), StandardCharsets.UTF_8);
        rejectVaultedExtraVars(filename, content);
        try {
            if (filename.toLowerCase().endsWith(".json")) {
                var result = JacksonMapper.ofJson().readValue(content, new TypeReference<Map<String, Object>>() {
                });
                return result != null ? result : Collections.emptyMap();
            } else {
                var result = JacksonMapper.ofYaml().readValue(content, new TypeReference<Map<String, Object>>() {
                });
                return result != null ? result : Collections.emptyMap();
            }
        } catch (JsonProcessingException e) {
            var loc = e.getLocation();
            var locationDetails = (loc != null && loc.getLineNr() > 0)
                ? " (line " + loc.getLineNr() + ", column " + loc.getColumnNr() + ")"
                : "";
            throw new IllegalArgumentException("Failed to parse extra variables file '" + filename + "'" + locationDetails + ": expected a YAML or JSON mapping/dictionary.");
        } catch (Exception e) {
            throw new IllegalArgumentException("Failed to parse extra variables file '" + filename + "': expected a YAML or JSON mapping/dictionary.");
        }
    }

    private static int findVaultTagLine(String content) {
        try (var parser = JacksonMapper.ofYaml().getFactory().createParser(content)) {
            while (parser.nextToken() != null) {
                var tag = parser.getTypeId();
                // Set.of(...).contains(null) throws, and most tokens carry no tag.
                if (tag != null && VAULT_TAGS.contains(tag)) {
                    return parser.currentTokenLocation().getLineNr();
                }
            }
        } catch (IOException | RuntimeException e) {
            // unparseable: the loader reports the parse error
        }
        return -1;
    }

    static void rejectVaultedExtraVars(String filename, String content) {
        if (content == null || content.isBlank()) {
            return;
        }
        var leading = content.startsWith("\uFEFF") ? content.substring(1) : content;
        if (leading.stripLeading().startsWith(ANSIBLE_VAULT_HEADER)) {
            throw new IllegalArgumentException(
                "extraVarsFile '" + filename + "' is an Ansible Vault-encrypted file (starts with '" + ANSIBLE_VAULT_HEADER + "'). " +
                    "Encrypted extra-vars files are not supported because the plugin cannot decrypt them. " +
                    "Decrypt the file before use, or pass the values through runnerEnv.extraVars " +
                    "(for example: extraVars: { db_password: \"{{ secret('DB_PASSWORD') }}\" })."
            );
        }
        var vaultLine = filename.toLowerCase().endsWith(".json") ? -1 : findVaultTagLine(content);
        if (vaultLine > 0) {
            throw new IllegalArgumentException(
                "extraVarsFile '" + filename + "' (line " + vaultLine + ") contains inline Ansible Vault values (!vault), which are not supported. " +
                    "The vault tag is dropped when the file is converted to JSON, so the ciphertext would be passed to Ansible " +
                    "as a plain variable value. Decrypt the file before use, or pass the values through runnerEnv.extraVars " +
                    "(for example: extraVars: { db_password: \"{{ secret('DB_PASSWORD') }}\" })."
            );
        }
    }

    @SuppressWarnings("unchecked")
    private void deepMerge(Map<String, Object> target, Map<String, Object> source) {
        if (source == null) {
            return;
        }
        for (var entry : source.entrySet()) {
            var key = entry.getKey();
            var sourceVal = entry.getValue();
            var targetVal = target.get(key);

            if (targetVal instanceof Map<?, ?> && sourceVal instanceof Map<?, ?>) {
                var targetSubMap = new HashMap<String, Object>((Map<String, Object>) targetVal);
                deepMerge(targetSubMap, (Map<String, Object>) sourceVal);
                target.put(key, targetSubMap);
            } else {
                target.put(key, sourceVal);
            }
        }
    }

    private ExecutionTelemetry parseTelemetry(RunContext runContext, Path identArtifactsDir, int processExitCode, LogsMode logsMode, boolean streamLogs, boolean saveArtifacts,
        long maxLogLines, AnsibleRunnerLogConsumer logConsumer, SecretMasker secretMasker) {
        var status = "failed";
        Integer rc = processExitCode;
        String runnerOutputTail = null;
        var failedHostsSet = new LinkedHashSet<String>();
        var failedTasks = new ArrayList<Map<String, Object>>();
        var stats = new HashMap<String, Object>();
        var artifacts = new LinkedHashMap<String, Object>();
        var summaryBuilder = RunnerSummary.builder()
            .ok(0)
            .changed(0)
            .failures(0)
            .unreachable(0)
            .skipped(0);
        var tasksMap = new LinkedHashMap<String, RunnerTaskInfo>();
        var fullResultsRef = saveArtifacts ? "`artifactsUri`" : null;
        var streamedTaskLogs = 0L;
        var criticalTaskOverflow = 0L;

        if (!Files.exists(identArtifactsDir)) {
            if (processExitCode == 0) {
                throw new IllegalStateException("Ansible runner execution failed: process completed with exit code 0, but artifacts directory was not found at: " + identArtifactsDir);
            }
        }

        if (Files.exists(identArtifactsDir)) {
            var statusFile = identArtifactsDir.resolve("status");
            if (Files.exists(statusFile)) {
                try {
                    status = Files.readString(statusFile, StandardCharsets.UTF_8).trim();
                } catch (IOException e) {
                    runContext.logger().warn("Failed to read status file: {}", e.getMessage());
                }
            }

            var rcFile = identArtifactsDir.resolve("rc");
            if (Files.exists(rcFile)) {
                try {
                    var rawRc = Files.readString(rcFile, StandardCharsets.UTF_8).trim();
                    try {
                        rc = Integer.parseInt(rawRc);
                    } catch (NumberFormatException e) {
                        // ansible-runner writes None when ansible-playbook got no exit status; the process exit code is 0 then
                        rc = null;
                        runContext.logger().warn("ansible-runner did not record a return code (rc file: '{}')", rawRc);
                    }
                } catch (IOException e) {
                    runContext.logger().warn("Failed to read rc file: {}", e.getMessage());
                }
            }

            if (rc == null) {
                runnerOutputTail = readRunnerOutputTail(identArtifactsDir, secretMasker);
            }

            var jobEventsDir = identArtifactsDir.resolve("job_events");
            if (Files.isDirectory(jobEventsDir)) {
                try (var stream = Files.list(jobEventsDir)) {
                    var eventFiles = stream
                        .filter(p -> p.toString().endsWith(".json"))
                        .sorted(Comparator.comparingInt(AnsibleRunner::eventFileCounter))
                        .toList();

                    var rescuedRemainingByHost = new HashMap<String, Integer>();
                    for (var i = eventFiles.size() - 1; i >= 0; i--) {
                        try {
                            var root = JacksonMapper.ofJson().readTree(eventFiles.get(i).toFile());
                            if ("playbook_on_stats".equals(root.path("event").asText(""))) {
                                var rescuedNode = root.path("event_data").path("rescued");
                                if (rescuedNode.isObject()) {
                                    rescuedNode.properties().forEach(entry ->
                                    {
                                        var count = entry.getValue().asInt(0);
                                        if (count > 0) {
                                            rescuedRemainingByHost.merge(entry.getKey(), count, Integer::sum);
                                        }
                                    });
                                }
                                break;
                            }
                        } catch (Exception ignored) {
                        }
                    }

                    for (var eventFile : eventFiles) {
                        try {
                            var root = JacksonMapper.ofJson().readTree(eventFile.toFile());
                            var event = root.path("event").asText("");
                            var eventData = root.path("event_data");

                            var host = eventData.path("remote_addr").asText(eventData.path("host").asText(""));
                            var logHost = eventData.path("host").asText(host);
                            var taskName = eventData.path("task").asText("");
                            var playName = eventData.path("play").asText("");
                            var action = eventData.path("task_action").asText("");
                            var taskUuid = eventData.path("task_uuid").asText("");
                            if (taskUuid.isBlank()) {
                                taskUuid = taskName.isBlank() ? "task-" + eventFileCounter(eventFile) : taskName;
                            }

                            if ("runner_on_failed".equals(event) || "runner_on_unreachable".equals(event)) {
                                if (!host.isBlank() && failedHostsSet.size() < 1000) {
                                    failedHostsSet.add(host);
                                }
                                var failedTask = new LinkedHashMap<String, Object>();
                                failedTask.put("host", host);
                                failedTask.put("task", taskName);
                                failedTask.put("play", playName);
                                failedTask.put("event", event);
                                var msg = secretMasker.mask(eventData.path("res").path("msg").asText(""));
                                if (!msg.isBlank()) {
                                    failedTask.put("error", msg);
                                }
                                if (failedTasks.size() < 1000) {
                                    failedTasks.add(failedTask);
                                }
                            }

                            if ("playbook_on_task_start".equals(event) || "playbook_on_handler_task_start".equals(event) || "playbook_on_cleanup_task_start".equals(event)) {
                                var taskInfo = tasksMap.computeIfAbsent(taskUuid, k -> new RunnerTaskInfo());
                                taskInfo.taskName = taskName;
                                taskInfo.playName = playName;
                                taskInfo.action = action;
                                var eventCreated = DynamicTaskRunHelper.parseInstant(root.path("created").asText(null));
                                if (taskInfo.startedAt == null && eventCreated != null) {
                                    taskInfo.startedAt = eventCreated;
                                }
                            } else if (isTerminalHostEvent(event)) {
                                var taskInfo = tasksMap.computeIfAbsent(taskUuid, k -> new RunnerTaskInfo());
                                if (taskInfo.taskName == null || taskInfo.taskName.isBlank()) {
                                    taskInfo.taskName = taskName;
                                }
                                if (taskInfo.playName == null || taskInfo.playName.isBlank()) {
                                    taskInfo.playName = playName;
                                }
                                if (taskInfo.action == null || taskInfo.action.isBlank()) {
                                    taskInfo.action = action;
                                }

                                if (!host.isBlank()) {
                                    var resNode = eventData.path("res");
                                    var isIgnored = resNode.path("ignore_errors").asBoolean(false)
                                        || eventData.path("ignore_errors").asBoolean(false)
                                        || ("runner_on_unreachable".equals(event)
                                            && (resNode.path("ignore_unreachable").asBoolean(false) || eventData.path("ignore_unreachable").asBoolean(false)));
                                    String hostStatus;
                                    if ("runner_on_failed".equals(event)) {
                                        if (isIgnored) {
                                            hostStatus = "ignored";
                                        } else {
                                            var rescuedLeft = rescuedRemainingByHost.getOrDefault(logHost, 0);
                                            if (rescuedLeft > 0) {
                                                rescuedRemainingByHost.put(logHost, rescuedLeft - 1);
                                                hostStatus = "rescued";
                                            } else {
                                                hostStatus = "failed";
                                            }
                                        }
                                    } else if ("runner_on_unreachable".equals(event)) {
                                        hostStatus = isIgnored ? "ignored" : "unreachable";
                                    } else if ("runner_on_skipped".equals(event)) {
                                        hostStatus = "skipped";
                                    } else {
                                        hostStatus = resNode.path("changed").asBoolean(false) ? "changed" : "ok";
                                    }

                                    if (DynamicTaskRunHelper.isFailure(hostStatus)) {
                                        taskInfo.failed = true;
                                    }

                                    var isCritical = DynamicTaskRunHelper.isFailure(hostStatus) || DynamicTaskRunHelper.isIgnored(hostStatus);
                                    var canLog = maxLogLines <= 0 || streamedTaskLogs < maxLogLines
                                        || (isCritical && criticalTaskOverflow < AnsibleRunnerLogConsumer.CRITICAL_OVERFLOW_LIMIT);
                                    if (streamLogs && canLog) {
                                        var fullLogs = logsMode == LogsMode.FULL;
                                        Map<String, Object> resMap = null;
                                        if (resNode.isObject() && (fullLogs || isCritical)) {
                                            resMap = JacksonMapper.ofJson().convertValue(resNode, new TypeReference<>() {
                                            });
                                        }
                                        for (var log : DynamicTaskRunHelper.hostLogs(logHost, hostStatus, resMap, fullLogs, fullResultsRef, secretMasker::mask)) {
                                            if (maxLogLines > 0 && streamedTaskLogs >= maxLogLines) {
                                                if (!isCritical || criticalTaskOverflow >= AnsibleRunnerLogConsumer.CRITICAL_OVERFLOW_LIMIT) {
                                                    if (logConsumer != null) {
                                                        logConsumer.warnTruncatedOnce();
                                                    }
                                                    break;
                                                }
                                                criticalTaskOverflow++;
                                            }
                                            streamedTaskLogs++;
                                            taskInfo.logs.add(log);
                                        }
                                    } else if (streamLogs && maxLogLines > 0 && streamedTaskLogs >= maxLogLines && logConsumer != null) {
                                        logConsumer.warnTruncatedOnce();
                                    }

                                    var hostCreated = DynamicTaskRunHelper.parseInstant(root.path("created").asText(null));
                                    if (hostCreated != null) {
                                        if (taskInfo.endedAt == null || hostCreated.isAfter(taskInfo.endedAt)) {
                                            taskInfo.endedAt = hostCreated;
                                        }
                                        if (taskInfo.startedAt == null) {
                                            taskInfo.startedAt = hostCreated;
                                        }
                                    }
                                }
                            }

                            if ("playbook_on_stats".equals(event)) {
                                var changedNode = eventData.path("changed");
                                var failuresNode = eventData.path("failures");
                                var okNode = eventData.path("ok");
                                var unreachableNode = eventData.path("dark");
                                var skippedNode = eventData.path("skipped");

                                var totChanged = sumJsonNode(changedNode);
                                var totFailures = sumJsonNode(failuresNode);
                                var totOk = sumJsonNode(okNode);
                                var totUnreachable = sumJsonNode(unreachableNode);
                                var totSkipped = sumJsonNode(skippedNode);

                                summaryBuilder
                                    .changed(totChanged)
                                    .failures(totFailures)
                                    .ok(totOk)
                                    .unreachable(totUnreachable)
                                    .skipped(totSkipped);

                                var allHosts = new HashSet<String>();
                                addHostKeys(allHosts, changedNode);
                                addHostKeys(allHosts, failuresNode);
                                addHostKeys(allHosts, okNode);
                                addHostKeys(allHosts, unreachableNode);
                                addHostKeys(allHosts, skippedNode);

                                for (var h : allHosts) {
                                    var hStat = new HashMap<String, Object>();
                                    hStat.put("ok", okNode.path(h).asInt(0));
                                    hStat.put("changed", changedNode.path(h).asInt(0));
                                    hStat.put("failures", failuresNode.path(h).asInt(0));
                                    hStat.put("unreachable", unreachableNode.path(h).asInt(0));
                                    hStat.put("skipped", skippedNode.path(h).asInt(0));
                                    if (stats.size() < 1000)
                                        stats.put(h, hStat);

                                    if ((failuresNode.path(h).asInt(0) > 0 || unreachableNode.path(h).asInt(0) > 0)) {
                                        if (failedHostsSet.size() < 1000)
                                            failedHostsSet.add(h);
                                    }
                                }

                                var artifactDataNode = eventData.path("artifact_data");
                                if (artifactDataNode.isObject() && !artifactDataNode.isEmpty()) {
                                    var parsedArtifacts = JacksonMapper.ofJson().convertValue(
                                        artifactDataNode,
                                        new TypeReference<LinkedHashMap<String, Object>>() {
                                        }
                                    );
                                    if (parsedArtifacts != null && !parsedArtifacts.isEmpty()) {
                                        artifacts.putAll(secretMasker.maskMap(parsedArtifacts));
                                    }
                                }
                            }
                        } catch (Exception e) {
                            runContext.logger().warn("Failed to parse job event json: {}", e.getMessage());
                        }
                    }
                } catch (IOException e) {
                    runContext.logger().warn("Failed to list job events directory: {}", e.getMessage());
                }
            }
        }

        var taskEntries = tasksMap.values().stream()
            .map(taskInfo ->
            {
                var name = taskInfo.taskName != null && !taskInfo.taskName.isBlank()
                    ? taskInfo.taskName
                    : (taskInfo.action != null && !taskInfo.action.isBlank() ? taskInfo.action : "unnamed_task");
                var uid = (taskInfo.playName != null && !taskInfo.playName.isBlank() && !"null".equalsIgnoreCase(taskInfo.playName))
                    ? taskInfo.playName + " | " + name
                    : name;
                return new DynamicTaskRunHelper.TaskEntry(
                    secretMasker.mask(uid),
                    taskInfo.startedAt,
                    taskInfo.endedAt,
                    taskInfo.failed,
                    taskInfo.logs
                );
            })
            .toList();

        return new ExecutionTelemetry(status, rc, runnerOutputTail, new ArrayList<>(failedHostsSet), stats, artifacts, summaryBuilder.build(), failedTasks, taskEntries);
    }

    private static boolean isTerminalHostEvent(String event) {
        return switch (event) {
            case "runner_on_ok", "runner_on_failed", "runner_on_unreachable", "runner_on_skipped" -> true;
            default -> false;
        };
    }

    private static int eventFileCounter(Path p) {
        var name = p.getFileName().toString();
        var dash = name.indexOf('-');
        if (dash > 0) {
            try {
                return Integer.parseInt(name.substring(0, dash));
            } catch (NumberFormatException ignored) {
            }
        }
        return 0;
    }

    private static class RunnerTaskInfo {
        String taskName;
        String playName;
        String action;
        Instant startedAt;
        Instant endedAt;
        boolean failed;
        List<DynamicTaskRunLog> logs = new ArrayList<>();
    }

    private void validateCmdlineArg(String arg) {
        if (arg == null || arg.indexOf('\0') != -1 || WHITESPACE_PATTERN.matcher(arg).matches() || arg.startsWith("-")) {
            throw new IllegalArgumentException("Invalid cmdline argument: '" + arg + "'. Cannot contain whitespace, NUL bytes, or start with '-'.");
        }
    }

    private Path secureResolve(Path base, String userPath) {
        var resolved = base.resolve(userPath).normalize();
        if (!resolved.startsWith(base.normalize())) {
            throw new IllegalArgumentException("Path traversal blocked: " + userPath + " escapes the base directory.");
        }
        return resolved;
    }

    private int sumJsonNode(JsonNode node) {
        var sum = 0;
        if (node != null && node.isObject()) {
            var it = node.elements();
            while (it.hasNext()) {
                sum += it.next().asInt(0);
            }
        }
        return sum;
    }

    private void addHostKeys(Set<String> set, JsonNode node) {
        if (node != null && node.isObject()) {
            var it = node.fieldNames();
            while (it.hasNext()) {
                set.add(it.next());
            }
        }
    }

    private static String readRunnerOutputTail(Path identArtifactsDir, SecretMasker secretMasker) {
        var stdoutFile = identArtifactsDir.resolve("stdout");
        if (!Files.isRegularFile(stdoutFile)) {
            return null;
        }
        try (var channel = Files.newByteChannel(stdoutFile)) {
            var size = channel.size();
            var buffer = ByteBuffer.allocate((int) Math.min(size, RUNNER_OUTPUT_TAIL_BYTES));
            channel.position(size - buffer.capacity());
            while (buffer.hasRemaining()) {
                if (channel.read(buffer) < 0) {
                    break;
                }
            }
            // new String() replaces malformed bytes instead of throwing, e.g. a multi-byte character cut by the window
            var lines = new String(buffer.array(), 0, buffer.position(), StandardCharsets.UTF_8).lines()
                .map(String::strip)
                .filter(line -> !line.isEmpty())
                .toList();
            if (size > buffer.capacity() && !lines.isEmpty()) {
                lines = lines.subList(1, lines.size()); // first line may be cut by the window
            }
            if (lines.isEmpty()) {
                return null;
            }
            return secretMasker.mask(String.join("\n", lines.subList(Math.max(0, lines.size() - RUNNER_OUTPUT_TAIL_LINES), lines.size())));
        } catch (IOException e) {
            return null;
        }
    }

    static String failureMessage(String status, Integer rc, String runnerOutputTail, List<String> failedHosts) {
        if (rc != null) {
            return "Ansible Runner failed with status '" + status + "' and exit code " + rc + " on hosts: " + failedHosts;
        }
        return "Ansible Runner failed with status '" + status + "' and no exit code: ansible-playbook ended without an exit status "
            + "(killed by a signal, or it never started). Check that `containerImage` can run "
            + "ansible-runner and ansible-playbook. "
            + (runnerOutputTail != null ? "ansible-runner output:\n" + runnerOutputTail : "ansible-runner captured no output.");
    }

    private record ExecutionTelemetry(
        String status,
        Integer rc,
        String runnerOutputTail,
        List<String> failedHosts,
        Map<String, Object> stats,
        Map<String, Object> artifacts,
        RunnerSummary summary,
        List<Map<String, Object>> failedTasks,
        List<DynamicTaskRunHelper.TaskEntry> tasks) {
    }

    @Builder(toBuilder = true)
    @Getter
    public static class Output implements io.kestra.core.models.tasks.Output {
        @Schema(
            title = "Structured JSON telemetry report",
            description = "A compact JSON file containing task and host execution summaries. Note: this excludes individual loop items to prevent massive file sizes."
        )
        private URI resultsUri;

        @Schema(
            title = "Internal Ansible job events zip archive",
            description = "A ZIP file of the raw /runner/artifacts/ folder containing all uncompressed Ansible runner internal JSON events (including every loop iteration)."
        )
        private URI artifactsUri;

        @Schema(
            title = "Complete raw terminal output log",
            description = "The complete, raw text log of the playbook execution. This contains 100% of the log lines, even if UI streaming was capped."
        )
        private URI outputLogFile;

        @Schema(
            title = "Extracted custom output files",
            description = "Specific files generated by your playbook (e.g. report.csv) that were captured by the task's outputFiles property."
        )
        private Map<String, URI> outputFiles;

        @Schema(title = "Final execution status (successful, failed, timeout)")
        private String status;

        @Schema(
            title = "Return code of the runner process",
            description = """
                Null when ansible-runner recorded no return code, i.e. ansible-playbook ended without an exit status (killed by a signal, or it never started).
                """
        )
        private Integer rc;

        @Schema(title = "Total failed task count")
        private Integer failures;

        @Schema(title = "Total changed task count")
        private Integer changed;

        @Schema(title = "List of hostnames that experienced task failures")
        private List<String> failedHosts;

        @Schema(title = "Host-by-host statistics map")
        private Map<String, Object> stats;

        @Schema(
            title = "Workflow artifacts published via Ansible set_stats",
            description = """
                Key-value map populated by `ansible.builtin.set_stats` (with `per_host: false`, the default) and captured from `playbook_on_stats` (`event_data.artifact_data`).
                Values are accessible in downstream tasks via `{{ outputs.<taskId>.artifacts.<key> }}`.
                Configured runner secrets (from `runnerEnv` and sensitive keys in `env`) are automatically masked, and payloads exceeding `maxOutputsSize` are truncated inline while remaining available in `resultsUri`.
                Do not emit raw credentials, tokens, or Vault-decrypted secrets via `set_stats`: Ansible's `no_log: true` does not redact `artifact_data`, and task outputs are persisted unencrypted in execution state. Store secrets in a secret manager and pass only references or metadata.
                """
        )
        private Map<String, Object> artifacts;

        @Schema(title = "Structured summary metrics")
        private RunnerSummary summary;
    }
}
