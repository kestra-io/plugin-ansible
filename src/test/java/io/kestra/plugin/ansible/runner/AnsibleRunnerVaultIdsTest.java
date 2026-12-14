package io.kestra.plugin.ansible.runner;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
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
class AnsibleRunnerVaultIdsTest {
    private static final String VAULT_PASSWORD_PROMPT = "^Vault password:\\s*?$";

    @Inject
    private RunContextFactory runContextFactory;

    private RunContext newRunContext() {
        var dummyTask = AnsibleRunner.builder().id("vault-ids-" + System.nanoTime()).type(AnsibleRunner.class.getName()).build();
        var runContext = (DefaultRunContext) runContextFactory.of(
            dummyTask,
            Map.of(
                "vaultIds", Map.of("dev", "dev-vault-pass-111", "prod", "prod-vault-pass-222"),
                "defaultVaultSecret", "default-vault-pass-000"
            )
        );
        return runContextFactory.initializer().forExecutor(runContext);
    }

    private AnsibleRunner task(ComprehensiveMockRunner runner, RunnerEnv runnerEnv) {
        return AnsibleRunner.builder()
            .taskRunner(runner)
            .outputLogFile(Property.ofValue(true))
            .failOnErrors(Property.ofValue(false))
            .runnerEnv(runnerEnv)
            .project(Project.builder().source(Property.ofValue("- hosts: localhost\n  tasks:\n    - ping:\n")).build())
            .inventory(Inventory.builder().inline(Property.ofValue("localhost ansible_connection=local\n")).build())
            .build();
    }

    @Test
    void vaultIdsAddVaultIdFlagsAndAnswerLabelledPrompts() throws Exception {
        var runContext = newRunContext();
        var runner = ComprehensiveMockRunner.builder().build();

        var output = task(runner, RunnerEnv.builder().vaultIds(Property.ofExpression("{{ vaultIds }}")).build()).run(runContext);

        var envBackup = runContext.workingDir().path().resolve("runner/env_backup");
        var cmdline = Files.readString(envBackup.resolve("cmdline"));
        assertThat(cmdline, containsString("--vault-id dev@prompt"));
        assertThat(cmdline, containsString("--vault-id prod@prompt"));
        assertThat(cmdline, not(containsString("--ask-vault-pass")));
        assertThat(cmdline, not(containsString("dev-vault-pass-111")));
        assertThat(cmdline, not(containsString("prod-vault-pass-222")));

        var passwords = JacksonMapper.ofJson().readValue(Files.readString(envBackup.resolve("passwords")), Map.class);
        assertThat(
            passwords, is(
                Map.of(
                    "^Vault password \\(dev\\):\\s*?$", "dev-vault-pass-111",
                    "^Vault password \\(prod\\):\\s*?$", "prod-vault-pass-222"
                )
            )
        );

        try (var is = runContext.storage().getFile(output.getOutputLogFile())) {
            var logContent = new String(is.readAllBytes(), StandardCharsets.UTF_8);
            assertThat(logContent, not(containsString("dev-vault-pass-111")));
            assertThat(logContent, not(containsString("prod-vault-pass-222")));
        }
    }

    @Test
    void vaultIdsCombineWithDefaultVaultPassword() throws Exception {
        var runContext = newRunContext();
        var runnerEnv = RunnerEnv.builder()
            .vaultPassword(Property.ofExpression("{{ defaultVaultSecret }}"))
            .vaultIds(Property.ofExpression("{{ vaultIds }}"))
            .build();

        task(ComprehensiveMockRunner.builder().build(), runnerEnv).run(runContext);

        var envBackup = runContext.workingDir().path().resolve("runner/env_backup");
        var cmdline = Files.readString(envBackup.resolve("cmdline"));
        assertThat(cmdline, containsString("--ask-vault-pass"));
        assertThat(cmdline, containsString("--vault-id dev@prompt"));
        assertThat(cmdline, containsString("--vault-id prod@prompt"));

        var passwords = JacksonMapper.ofJson().readValue(Files.readString(envBackup.resolve("passwords")), Map.class);
        assertThat(passwords.get(VAULT_PASSWORD_PROMPT), is("default-vault-pass-000"));
        assertThat(passwords.get("^Vault password \\(dev\\):\\s*?$"), is("dev-vault-pass-111"));
        assertThat(passwords.get("^Vault password \\(prod\\):\\s*?$"), is("prod-vault-pass-222"));
    }

    @Test
    void invalidVaultIdLabelsFailWithAClearMessage() {
        assertInvalidLabel(Map.of("dev team", "pass"), "'dev team'");
        assertInvalidLabel(Map.of("dev@corp", "pass"), "'dev@corp'");
        assertInvalidLabel(Map.of("-prod", "pass"), "'-prod'");
    }

    private void assertInvalidLabel(Map<String, String> vaultIds, String offendingLabel) {
        var runContext = newRunContext();
        var runnerEnv = RunnerEnv.builder().vaultIds(Property.ofValue(vaultIds)).build();

        var e = assertThrows(IllegalArgumentException.class, () -> task(ComprehensiveMockRunner.builder().build(), runnerEnv).run(runContext));
        assertThat(e.getMessage(), containsString("runnerEnv.vaultIds label " + offendingLabel));
    }

    @Test
    void blankVaultIdPasswordFailsAndNamesTheLabel() {
        var runContext = newRunContext();
        var runnerEnv = RunnerEnv.builder().vaultIds(Property.ofValue(Map.of("prod", "  "))).build();

        var e = assertThrows(IllegalArgumentException.class, () -> task(ComprehensiveMockRunner.builder().build(), runnerEnv).run(runContext));
        assertThat(e.getMessage(), containsString("runnerEnv.vaultIds['prod']"));
    }

    @Test
    void noVaultIdsLeavesCommandLineUnchanged() throws Exception {
        var runContext = newRunContext();

        task(
            ComprehensiveMockRunner.builder().build(),
            RunnerEnv.builder().passwords(Property.ofValue(Map.of(VAULT_PASSWORD_PROMPT, "some-pass"))).build()
        ).run(runContext);

        var cmdline = runContext.workingDir().path().resolve("runner/env_backup/cmdline");
        assertThat(Files.readString(cmdline), not(containsString("--vault-id")));
    }
}
