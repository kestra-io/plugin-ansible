package io.kestra.plugin.ansible.runner;

import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;

import io.kestra.core.junit.annotations.KestraTest;
import io.kestra.core.models.property.Property;
import io.kestra.core.runners.DefaultRunContext;
import io.kestra.core.runners.RunContext;
import io.kestra.core.runners.RunContextFactory;
import io.kestra.core.serializers.JacksonMapper;
import io.kestra.plugin.ansible.runner.AnsibleRunnerComprehensiveTest.ComprehensiveMockRunner;
import io.kestra.plugin.ansible.runner.models.Inventory;
import io.kestra.plugin.ansible.runner.models.Project;
import io.kestra.plugin.ansible.runner.models.RunnerEnv;

import jakarta.inject.Inject;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.*;
import static org.junit.jupiter.api.Assertions.assertThrows;

@KestraTest
class AnsibleRunnerVaultPasswordTest {
    private static final String VAULT_SECRET = "vaultPass-7f3K9q";

    @Inject
    private RunContextFactory runContextFactory;

    private RunContext newRunContext() {
        var dummyTask = AnsibleRunner.builder().id("vault-" + System.nanoTime()).type(AnsibleRunner.class.getName()).build();
        var runContext = (DefaultRunContext) runContextFactory.of(dummyTask, Map.of("vaultSecret", VAULT_SECRET));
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
    void vaultPasswordAddsFlagAndAnswersPrompt() throws Exception {
        var runContext = newRunContext();
        var runner = ComprehensiveMockRunner.builder()
            .linesToLog(List.of("Vault password: " + VAULT_SECRET))
            .build();

        var output = task(runner, RunnerEnv.builder().vaultPassword(Property.ofExpression("{{ vaultSecret }}")).build()).run(runContext);

        var envBackup = runContext.workingDir().path().resolve("runner/env_backup");
        var cmdline = Files.readString(envBackup.resolve("cmdline"));
        assertThat(cmdline, containsString("--ask-vault-pass"));
        assertThat(cmdline, not(containsString(VAULT_SECRET)));

        var passwords = JacksonMapper.ofJson().readValue(Files.readString(envBackup.resolve("passwords")), Map.class);
        assertThat(passwords, is(Map.of(AnsibleRunner.VAULT_PASSWORD_PROMPT, VAULT_SECRET)));

        try (InputStream is = runContext.storage().getFile(output.getOutputLogFile())) {
            var logContent = new String(is.readAllBytes(), StandardCharsets.UTF_8);
            assertThat(logContent, not(containsString(VAULT_SECRET)));
        }
    }

    @Test
    void vaultPasswordIsMergedWithOtherPasswordsAndWinsOnTheSamePrompt() throws Exception {
        var runContext = newRunContext();
        var runnerEnv = RunnerEnv.builder()
            .passwords(
                Property.ofValue(
                    Map.of(
                        "^BECOME password:\\s*?$", "become-pass-123",
                        AnsibleRunner.VAULT_PASSWORD_PROMPT, "stale-vault-pass"
                    )
                )
            )
            .vaultPassword(Property.ofExpression("{{ vaultSecret }}"))
            .build();

        task(ComprehensiveMockRunner.builder().build(), runnerEnv).run(runContext);

        var passwords = JacksonMapper.ofJson().readValue(
            Files.readString(runContext.workingDir().path().resolve("runner/env_backup/passwords")), Map.class
        );
        assertThat(
            passwords, is(
                Map.of(
                    "^BECOME password:\\s*?$", "become-pass-123",
                    AnsibleRunner.VAULT_PASSWORD_PROMPT, VAULT_SECRET
                )
            )
        );
    }

    @Test
    void noVaultPasswordLeavesCommandLineUnchanged() throws Exception {
        var runContext = newRunContext();

        task(
            ComprehensiveMockRunner.builder().build(),
            RunnerEnv.builder().passwords(Property.ofValue(Map.of(AnsibleRunner.VAULT_PASSWORD_PROMPT, VAULT_SECRET))).build()
        ).run(runContext);

        var cmdline = runContext.workingDir().path().resolve("runner/env_backup/cmdline");
        assertThat(Files.readString(cmdline), not(containsString("--ask-vault-pass")));
    }

    @Test
    void blankVaultPasswordFailsWithAClearMessage() {
        var runContext = newRunContext();

        var e = assertThrows(
            IllegalArgumentException.class,
            () -> task(ComprehensiveMockRunner.builder().build(), RunnerEnv.builder().vaultPassword(Property.ofValue("  ")).build()).run(runContext)
        );
        assertThat(e.getMessage(), containsString("runnerEnv.vaultPassword"));
    }
}
