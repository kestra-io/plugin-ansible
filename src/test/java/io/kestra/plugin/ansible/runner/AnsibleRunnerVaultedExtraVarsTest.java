package io.kestra.plugin.ansible.runner;

import java.nio.file.Files;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;

import io.kestra.core.junit.annotations.KestraTest;
import io.kestra.core.models.property.Property;
import io.kestra.core.runners.DefaultRunContext;
import io.kestra.core.runners.RunContext;
import io.kestra.core.runners.RunContextFactory;
import io.kestra.plugin.ansible.runner.AnsibleRunnerComprehensiveTest.ComprehensiveMockRunner;
import io.kestra.plugin.ansible.runner.models.Inventory;
import io.kestra.plugin.ansible.runner.models.Project;
import io.kestra.plugin.ansible.runner.models.RunnerEnv;

import jakarta.inject.Inject;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.*;
import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertThrows;

@KestraTest
class AnsibleRunnerVaultedExtraVarsTest {
    private static final String CIPHERTEXT = "613635333736333";

    @Inject
    private RunContextFactory runContextFactory;

    private RunContext newRunContext() {
        var dummyTask = AnsibleRunner.builder().id("vaulted-vars-" + System.nanoTime()).type(AnsibleRunner.class.getName()).build();
        var runContext = (DefaultRunContext) runContextFactory.of(dummyTask, Map.of());
        return runContextFactory.initializer().forExecutor(runContext);
    }

    private AnsibleRunner task(List<String> extraVarsFiles) {
        return task(extraVarsFiles, true);
    }

    private AnsibleRunner task(List<String> extraVarsFiles, boolean failOnErrors) {
        return AnsibleRunner.builder()
            .taskRunner(ComprehensiveMockRunner.builder().build())
            .outputLogFile(Property.ofValue(true))
            .failOnErrors(Property.ofValue(failOnErrors))
            .runnerEnv(RunnerEnv.builder().extraVarsFiles(Property.ofValue(extraVarsFiles)).build())
            .project(Project.builder().source(Property.ofValue("- hosts: localhost\n  tasks:\n    - ping:\n")).build())
            .inventory(Inventory.builder().inline(Property.ofValue("localhost ansible_connection=local\n")).build())
            .build();
    }

    @Test
    void wholeFileEncryptedExtraVarsFailsWithActionableMessage() throws Exception {
        var runContext = newRunContext();
        Files.writeString(runContext.workingDir().path().resolve("whole.yml"), "$ANSIBLE_VAULT;1.1;AES256\n" + CIPHERTEXT + "\n");

        var e = assertThrows(IllegalArgumentException.class, () -> task(List.of("whole.yml")).run(runContext));

        assertAll(
            () -> assertThat(e.getMessage(), containsString("whole.yml")),
            () -> assertThat(e.getMessage(), containsString("Ansible Vault-encrypted")),
            () -> assertThat(e.getMessage(), containsString("runnerEnv.extraVars")),
            () -> assertThat(e.getMessage(), not(containsString(CIPHERTEXT)))
        );
    }

    @Test
    void inlineVaultedValueFailsInsteadOfPassingCiphertext() throws Exception {
        var runContext = newRunContext();
        Files.writeString(
            runContext.workingDir().path().resolve("inline.yml"),
            """
                db_password: !vault |
                  %s
                db_user: admin
                """.formatted(CIPHERTEXT)
        );

        var e = assertThrows(IllegalArgumentException.class, () -> task(List.of("inline.yml")).run(runContext));

        assertAll(
            () -> assertThat(e.getMessage(), containsString("inline.yml")),
            () -> assertThat(e.getMessage(), containsString("inline Ansible Vault values (!vault)")),
            () -> assertThat(e.getMessage(), containsString("runnerEnv.extraVars")),
            () -> assertThat(e.getMessage(), not(containsString(CIPHERTEXT)))
        );
    }

    @Test
    void plainExtraVarsFileStillLoadsAndMerges() throws Exception {
        var runContext = newRunContext();
        Files.writeString(runContext.workingDir().path().resolve("plain.yml"), "db_user: admin\nretries: 3\n");

        task(List.of("plain.yml"), false).run(runContext);

        var extravars = runContext.workingDir().path().resolve("runner/env_backup/extravars");
        assertThat(Files.exists(extravars), is(true));
        var content = Files.readString(extravars);
        assertThat(content, containsString("\"db_user\":\"admin\""));
        assertThat(content, containsString("\"retries\":3"));
    }

    @Test
    void plainValueThatMentionsVaultIsNotRejected() {
        AnsibleRunner.rejectVaultedExtraVars("plain.yml", "note: use !vault only in encrypted files\ndb_user: admin\n");
    }

    @Test
    void jsonValueThatMentionsVaultIsNotRejected() {
        AnsibleRunner.rejectVaultedExtraVars("plain.json", "{\"note\":\"key: !vault\"}");
    }
}
