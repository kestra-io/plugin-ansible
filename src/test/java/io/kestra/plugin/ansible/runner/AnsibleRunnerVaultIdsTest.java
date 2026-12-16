package io.kestra.plugin.ansible.runner;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.time.Duration;
import java.util.Collections;
import java.util.LinkedHashMap;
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
import io.kestra.core.serializers.JacksonMapper;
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
class AnsibleRunnerVaultIdsTest {
    private static final String DEFAULT_SECRET = "default-vault-pass-000";
    private static final String DEV_SECRET = "dev-vault-pass-111";
    private static final String PROD_SECRET = "prod-vault-pass-222";
    private static final String DEV_PROMPT = "^Vault password \\(dev\\):\\s*?$";
    private static final String PROD_EU_PROMPT = "^Vault password \\(prod\\.eu\\):\\s*?$";
    private static final String BROAD_PROMPT = "^Vault password.*";
    private static final String BECOME_PROMPT = "^BECOME password.*";
    // ansible-vault 2.22.1 ciphertexts of DEFAULT_SECRET, DEV_SECRET (dev) and PROD_SECRET (prod.eu)
    private static final String VAULTED_PLAYBOOK = """
        - hosts: localhost
          gather_facts: false
          vars:
            default_secret: !vault |
                      $ANSIBLE_VAULT;1.1;AES256
                      35306536643131373335393937363861383736326663383734623763353134366464633563396534
                      3062633965373762316164333361313065646233363933310a376164363266373665386531643766
                      39396336336635343637356164366635653039336635336130393436373337613965323336393830
                      6661663136306334370a663535303766663834623466656634393963386335626665616535356431
                      39653333386536623532333463313030333964343038613832633465333933313531
            dev_secret: !vault |
                      $ANSIBLE_VAULT;1.2;AES256;dev
                      30613130636138663961626537616231636230323233383864366362306333333434343739373630
                      6538363763393137613631383835303562373334323933630a616338613236346531616332643837
                      35663830306136353466636134346566666434356161386661343134623166353331323166353166
                      6237366466633331380a666431363863633736383435663337383139636230376361616430623966
                      64346131306630626435626431343131303265663566393563333433656535346266
            prod_secret: !vault |
                      $ANSIBLE_VAULT;1.2;AES256;prod.eu
                      35396535383030343333643266643239636632313936346563633464356636666364366531336537
                      3261653634653237613038373063336434303034633066650a343264386162383866653738396362
                      64353936313531356530333763363338633332303435333536643138643564386162336138323136
                      6366356332653230380a373435346537363465396432643136626361636431346330386665626665
                      63373730373434643330393133303037653835316338383963663537366637333164
          tasks:
            - ansible.builtin.assert:
                that:
                  - default_secret == "decrypted-default-value"
                  - dev_secret == "decrypted-dev-value"
                  - prod_secret == "decrypted-prod-value"
        """;

    @Inject
    private RunContextFactory runContextFactory;

    private RunContext newRunContext() {
        var dummyTask = AnsibleRunner.builder().id(IdUtils.create()).type(AnsibleRunner.class.getName()).build();
        var configuredPasswords = new LinkedHashMap<String, String>();
        configuredPasswords.put(BROAD_PROMPT, "broad-pass");
        configuredPasswords.put(DEV_PROMPT, "stale-dev-pass");
        configuredPasswords.put(BECOME_PROMPT, "become-pass");
        var runContext = (DefaultRunContext) runContextFactory.of(
            dummyTask,
            Map.of(
                "vaultIds", Map.of("dev", DEV_SECRET, "prod.eu", PROD_SECRET),
                "defaultVaultSecret", DEFAULT_SECRET,
                "passwords", configuredPasswords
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
    void vaultIdsAnswerLabelledPromptsAlongsideTheDefaultVault() throws Exception {
        var runContext = newRunContext();
        var runner = ComprehensiveMockRunner.builder()
            .linesToLog(
                List.of(
                    "Vault password: %s".formatted(DEFAULT_SECRET),
                    "Vault password (dev): %s".formatted(DEV_SECRET),
                    "Vault password (prod.eu): %s".formatted(PROD_SECRET)
                )
            )
            .build();
        var runnerEnv = RunnerEnv.builder()
            .passwords(Property.ofExpression("{{ passwords }}"))
            .vaultPassword(Property.ofExpression("{{ defaultVaultSecret }}"))
            .vaultIds(Property.ofExpression("{{ vaultIds }}"))
            .build();

        var output = task(runner, runnerEnv).run(runContext);

        var envBackup = runContext.workingDir().path().resolve("runner/env_backup");
        var cmdline = Files.readString(envBackup.resolve("cmdline"));
        assertThat(cmdline, containsString("--ask-vault-pass"));
        assertThat(cmdline, containsString("--vault-id %s@prompt".formatted("dev")));
        assertThat(cmdline, containsString("--vault-id %s@prompt".formatted("prod.eu")));
        assertThat(cmdline, not(containsString(DEV_SECRET)));
        assertThat(cmdline, not(containsString(PROD_SECRET)));

        var passwords = JacksonMapper.ofJson().readValue(Files.readString(envBackup.resolve("passwords")), Map.class);
        assertThat(
            passwords, is(
                Map.of(
                    "^Vault password:\\s*?$", DEFAULT_SECRET,
                    DEV_PROMPT, DEV_SECRET,
                    PROD_EU_PROMPT, PROD_SECRET,
                    BROAD_PROMPT, "broad-pass",
                    BECOME_PROMPT, "become-pass"
                )
            )
        );
        // ansible-runner uses the first match, so a broad pattern must not come before a vault prompt.
        assertThat(List.copyOf(passwords.keySet()), is(List.of("^Vault password:\\s*?$", DEV_PROMPT, PROD_EU_PROMPT, BROAD_PROMPT, BECOME_PROMPT)));

        try (var is = runContext.storage().getFile(output.getOutputLogFile())) {
            var logContent = new String(is.readAllBytes(), StandardCharsets.UTF_8);
            assertThat(logContent, containsString("Vault password (dev):"));
            assertThat(logContent, not(containsString(DEFAULT_SECRET)));
            assertThat(logContent, not(containsString(DEV_SECRET)));
            assertThat(logContent, not(containsString(PROD_SECRET)));
        }
    }

    // Real ansible-runner in the default image, a prompt mismatch hangs until the task timeout
    @Test
    @Timeout(value = 15, unit = TimeUnit.MINUTES)
    void defaultAndLabelledVaultsDecryptInARealRunner() throws Exception {
        var task = AnsibleRunner.builder()
            .id(IdUtils.create())
            .type(AnsibleRunner.class.getName())
            .outputLogFile(Property.ofValue(true))
            .timeout(Property.ofValue(Duration.ofMinutes(3)))
            .runnerEnv(
                RunnerEnv.builder()
                    .passwords(Property.ofValue(Map.of(BROAD_PROMPT, "broad-pass")))
                    .vaultPassword(Property.ofValue(DEFAULT_SECRET))
                    .vaultIds(Property.ofValue(Map.of("dev", DEV_SECRET, "prod.eu", PROD_SECRET)))
                    .build()
            )
            .project(Project.builder().source(Property.ofValue(VAULTED_PLAYBOOK)).build())
            .inventory(Inventory.builder().inline(Property.ofValue("localhost ansible_connection=local\n")).build())
            .build();
        var runContext = TestsUtils.mockRunContext(runContextFactory, task, Map.of());

        var output = task.run(runContext);

        assertThat(output.getStatus(), is("successful"));
        assertThat(output.getFailures(), is(0));
        try (var is = runContext.storage().getFile(output.getOutputLogFile())) {
            var logContent = new String(is.readAllBytes(), StandardCharsets.UTF_8);
            assertThat(logContent, containsString("All assertions passed"));
            assertThat(logContent, not(containsString(DEFAULT_SECRET)));
            assertThat(logContent, not(containsString(DEV_SECRET)));
            assertThat(logContent, not(containsString(PROD_SECRET)));
        }
    }

    @Test
    void invalidVaultIdLabelsFailWithAClearMessage() {
        for (var label : List.of("", "  ", "dev team", "dev@corp", "-prod", ".prod", "a'b", "x\"y\"", "dev;id")) {
            var runContext = newRunContext();
            var runnerEnv = RunnerEnv.builder().vaultIds(Property.ofValue(Map.of(label, "pass"))).build();

            var e = assertThrows(IllegalArgumentException.class, () -> task(ComprehensiveMockRunner.builder().build(), runnerEnv).run(runContext));
            assertThat(e.getMessage(), containsString("runnerEnv.vaultIds label '%s' is invalid".formatted(label)));
        }
    }

    @Test
    void nullPasswordFailsAndNamesThePrompt() {
        var runContext = newRunContext();
        var runnerEnv = RunnerEnv.builder().passwords(Property.ofValue(Collections.singletonMap(BECOME_PROMPT, null))).build();

        var e = assertThrows(IllegalArgumentException.class, () -> task(ComprehensiveMockRunner.builder().build(), runnerEnv).run(runContext));
        assertThat(e.getMessage(), containsString("runnerEnv.passwords['%s']".formatted(BECOME_PROMPT)));
    }

    @Test
    void blankVaultIdPasswordFailsAndNamesTheLabel() {
        var runContext = newRunContext();
        var runnerEnv = RunnerEnv.builder().vaultIds(Property.ofValue(Map.of("prod", "  "))).build();

        var e = assertThrows(IllegalArgumentException.class, () -> task(ComprehensiveMockRunner.builder().build(), runnerEnv).run(runContext));
        assertThat(e.getMessage(), containsString("runnerEnv.vaultIds['prod']"));
    }
}
