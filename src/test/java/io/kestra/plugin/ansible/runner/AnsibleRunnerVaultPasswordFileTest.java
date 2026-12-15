package io.kestra.plugin.ansible.runner;

import java.io.FileNotFoundException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.attribute.PosixFilePermissions;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import io.kestra.core.junit.annotations.KestraTest;
import io.kestra.core.models.property.Property;
import io.kestra.core.runners.DefaultRunContext;
import io.kestra.core.runners.RunContext;
import io.kestra.core.runners.RunContextFactory;
import io.kestra.core.utils.IdUtils;
import io.kestra.core.utils.TestsUtils;
import io.kestra.plugin.ansible.runner.AnsibleRunnerComprehensiveTest.ComprehensiveMockRunner;
import io.kestra.plugin.ansible.runner.models.Inventory;
import io.kestra.plugin.ansible.runner.models.Project;
import io.kestra.plugin.ansible.runner.models.RunnerEnv;

import jakarta.inject.Inject;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.*;
import static org.junit.jupiter.api.Assertions.assertThrows;

@KestraTest
class AnsibleRunnerVaultPasswordFileTest {
    private static final String DEFAULT_SECRET = "vaultFile-4mQ8z";
    private static final String DEV_SECRET = "devVault-2Lp7w";
    private static final String CLIENT_SCRIPT = "#!/bin/sh\necho %s\n".formatted(DEFAULT_SECRET);
    // ansible-vault 2.22.1 ciphertexts of DEFAULT_SECRET (no label) and DEV_SECRET (dev)
    private static final String VAULTED_PLAYBOOK = """
        - hosts: localhost
          gather_facts: false
          vars:
            default_value: !vault |
                      $ANSIBLE_VAULT;1.1;AES256
                      65346336653433653738393333303765303333313336313465636335303166386135666265396265
                      3966616531396438396235323831323634386561303332390a663266323462643865303835343930
                      31303839663064663035613132333362353936666262326230616136383831633433633662353038
                      6464656536313563350a643538616538313664616261626138393938613433313934373231373736
                      3739
            dev_value: !vault |
                      $ANSIBLE_VAULT;1.2;AES256;dev
                      34633232326537653935393439643763326262366466353031616636623166663432636165373637
                      6466643465626666313433356635376566366535373662370a346236313339363532383663393135
                      63396363386464626236623861396164383031633265383032343036396366346337353665393637
                      6562656365363363390a396463343463303764343137313237633336666538323731353466366266
                      6430
          tasks:
            - ansible.builtin.assert:
                that:
                  - default_value == "hello-default"
                  - dev_value == "hello-dev"
        """;

    @Inject
    private RunContextFactory runContextFactory;

    private RunContext newRunContext() {
        var dummyTask = AnsibleRunner.builder().id(IdUtils.create()).type(AnsibleRunner.class.getName()).build();
        var runContext = (DefaultRunContext) runContextFactory.of(dummyTask, Map.of());
        return runContextFactory.initializer().forExecutor(runContext);
    }

    private AnsibleRunner task(ComprehensiveMockRunner runner, RunnerEnv runnerEnv) {
        return AnsibleRunner.builder()
            .taskRunner(runner)
            .outputLogFile(Property.ofValue(true))
            .runnerEnv(runnerEnv)
            .project(Project.builder().source(Property.ofValue("- hosts: localhost\n  tasks:\n    - ping:\n")).build())
            .inventory(Inventory.builder().inline(Property.ofValue("localhost ansible_connection=local\n")).build())
            .build();
    }

    @Test
    void plainPasswordFileIsCopiedNotExecutableAndMasked() throws Exception {
        var runContext = newRunContext();
        var workingDir = runContext.workingDir().path();
        Files.writeString(workingDir.resolve("vault-pass.txt"), "%s\n".formatted(DEFAULT_SECRET));
        var runner = ComprehensiveMockRunner.builder()
            .linesToLog(List.of("Vault password from file: %s".formatted(DEFAULT_SECRET)))
            .build();
        var runnerEnv = RunnerEnv.builder()
            .vaultPasswordFile(Property.ofValue("vault-pass.txt"))
            .vaultIds(Property.ofValue(Map.of("dev", DEV_SECRET)))
            .build();

        var output = task(runner, runnerEnv).run(runContext);

        var envBackup = workingDir.resolve("runner/env_backup");
        var cmdline = Files.readString(envBackup.resolve("cmdline"));
        assertThat(cmdline, containsString("--vault-password-file ../env/vault_password"));
        assertThat(cmdline, containsString("--vault-id dev@prompt"));
        assertThat(cmdline, not(containsString("--ask-vault-pass")));
        assertThat(cmdline, not(containsString(DEFAULT_SECRET)));

        var copy = envBackup.resolve("vault_password");
        assertThat(Files.readString(copy), is("%s\n".formatted(DEFAULT_SECRET)));
        assertThat(PosixFilePermissions.toString(Files.getPosixFilePermissions(copy)), is("rw-------"));
        assertThat(Files.exists(workingDir.resolve("runner/env")), is(false));

        try (var is = runContext.storage().getFile(output.getOutputLogFile())) {
            var logContent = new String(is.readAllBytes(), StandardCharsets.UTF_8);
            assertThat(logContent, containsString("Vault password from file:"));
            assertThat(logContent, not(containsString(DEFAULT_SECRET)));
        }
    }

    @Test
    void clientScriptFromInternalStorageIsMadeExecutable() throws Exception {
        var runContext = newRunContext();
        var local = runContext.workingDir().createTempFile(CLIENT_SCRIPT.getBytes(StandardCharsets.UTF_8), ".sh");
        var uri = runContext.storage().putFile(local.toFile());

        task(ComprehensiveMockRunner.builder().build(), RunnerEnv.builder().vaultPasswordFile(Property.ofValue(uri.toString())).build()).run(runContext);

        var copy = runContext.workingDir().path().resolve("runner/env_backup/vault_password");
        assertThat(Files.readString(copy), is(CLIENT_SCRIPT));
        assertThat(PosixFilePermissions.toString(Files.getPosixFilePermissions(copy)), is("rwx------"));
    }

    @Test
    void vaultPasswordAndVaultPasswordFileAreRejectedTogether() throws Exception {
        var runContext = newRunContext();
        Files.writeString(runContext.workingDir().path().resolve("vault-pass.txt"), DEFAULT_SECRET);
        var runnerEnv = RunnerEnv.builder()
            .vaultPassword(Property.ofValue(DEFAULT_SECRET))
            .vaultPasswordFile(Property.ofValue("vault-pass.txt"))
            .build();

        var e = assertThrows(IllegalArgumentException.class, () -> task(ComprehensiveMockRunner.builder().build(), runnerEnv).run(runContext));
        assertThat(e.getMessage(), containsString("Set either runnerEnv.vaultPassword or runnerEnv.vaultPasswordFile, not both"));
    }

    @Test
    void missingPasswordFileNamesTheProperty() {
        var runContext = newRunContext();
        var runnerEnv = RunnerEnv.builder().vaultPasswordFile(Property.ofValue("missing-vault-pass.txt")).build();

        var e = assertThrows(FileNotFoundException.class, () -> task(ComprehensiveMockRunner.builder().build(), runnerEnv).run(runContext));
        assertThat(e.getMessage(), containsString("Could not resolve vaultPasswordFile 'missing-vault-pass.txt'"));
    }

    @Test
    void emptyPasswordFileFailsBeforeTheRun() throws Exception {
        var runContext = newRunContext();
        Files.writeString(runContext.workingDir().path().resolve("vault-pass.txt"), " \n");
        var runnerEnv = RunnerEnv.builder().vaultPasswordFile(Property.ofValue("vault-pass.txt")).build();

        var e = assertThrows(IllegalArgumentException.class, () -> task(ComprehensiveMockRunner.builder().build(), runnerEnv).run(runContext));
        assertThat(e.getMessage(), containsString("runnerEnv.vaultPasswordFile 'vault-pass.txt' is empty"));
    }

    @Test
    @Timeout(value = 15, unit = TimeUnit.MINUTES)
    void plainPasswordFileAndVaultIdsDecryptInARealRunner() throws Exception {
        var task = realTask()
            .inputFiles(Map.of("vault-pass.txt", "%s\n".formatted(DEFAULT_SECRET)))
            .runnerEnv(
                RunnerEnv.builder()
                    .vaultPasswordFile(Property.ofValue("vault-pass.txt"))
                    .vaultIds(Property.ofValue(Map.of("dev", DEV_SECRET)))
                    .build()
            )
            .build();
        var runContext = TestsUtils.mockRunContext(runContextFactory, task, Map.of());

        assertDecrypted(runContext, task.run(runContext));
    }

    @Test
    @Timeout(value = 15, unit = TimeUnit.MINUTES)
    void clientScriptDecryptsInARealRunner() throws Exception {
        var builder = realTask();
        var runContext = TestsUtils.mockRunContext(runContextFactory, builder.build(), Map.of());
        var local = runContext.workingDir().createTempFile(CLIENT_SCRIPT.getBytes(StandardCharsets.UTF_8), ".sh");
        var uri = runContext.storage().putFile(local.toFile());
        var task = builder
            .runnerEnv(
                RunnerEnv.builder()
                    .vaultPasswordFile(Property.ofValue(uri.toString()))
                    .vaultIds(Property.ofValue(Map.of("dev", DEV_SECRET)))
                    .build()
            )
            .build();

        assertDecrypted(runContext, task.run(runContext));
    }

    private AnsibleRunner.AnsibleRunnerBuilder<?, ?> realTask() {
        return AnsibleRunner.builder()
            .id(IdUtils.create())
            .type(AnsibleRunner.class.getName())
            .outputLogFile(Property.ofValue(true))
            .timeout(Property.ofValue(Duration.ofMinutes(3)))
            .project(Project.builder().source(Property.ofValue(VAULTED_PLAYBOOK)).build())
            .inventory(Inventory.builder().inline(Property.ofValue("localhost ansible_connection=local\n")).build());
    }

    private void assertDecrypted(RunContext runContext, AnsibleRunner.Output output) throws Exception {
        assertThat(output.getStatus(), is("successful"));
        assertThat(output.getFailures(), is(0));
        try (var is = runContext.storage().getFile(output.getOutputLogFile())) {
            var logContent = new String(is.readAllBytes(), StandardCharsets.UTF_8);
            assertThat(logContent, containsString("All assertions passed"));
            assertThat(logContent, not(containsString(DEFAULT_SECRET)));
            assertThat(logContent, not(containsString(DEV_SECRET)));
        }
    }
}
