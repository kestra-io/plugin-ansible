package io.kestra.plugin.ansible.runner.models;

import java.util.List;
import java.util.Map;

import io.kestra.core.models.annotations.PluginProperty;
import io.kestra.core.models.property.Property;

import io.swagger.v3.oas.annotations.media.Schema;
import lombok.*;

@Builder
@Getter
@NoArgsConstructor
@AllArgsConstructor
public class RunnerEnv {

    @Schema(
        title = "Extra variables passed as JSON to /runner/env/extravars",
        description = "Arbitrary variables passed to Ansible as extra variables. Note: values under keys matching sensitive patterns (pass, secret, token, credential, private, api_key, access_key, ssh_key, cert_pass, auth, vault, dsn, connection_string) are automatically masked in logs, telemetry, and artifacts; for sensitive credentials, passing them via `passwords` is strongly recommended."
    )
    private Property<Map<String, Object>> extraVars;

    @Schema(
        title = "Files containing extra variables to be loaded into /runner/env/extravars",
        description = "List of file URIs or paths (supports JSON and YAML, e.g. `kestra:///...`, `nsfile://company.network/...`, or relative workspace paths). Files are loaded and merged in sequence, with values from later files and inline `extraVars` overriding earlier keys. Ansible Vault content is not supported: files encrypted as a whole (`$ANSIBLE_VAULT` header) or containing inline `!vault` values are rejected with an explicit error, because the ciphertext would otherwise be passed to Ansible as plain values. Decrypt the file first, or pass secrets through `extraVars`."
    )
    private Property<List<String>> extraVarsFiles;

    @Schema(
        title = "Environment variables for /runner/env/envvars",
        description = "Environment variables exported inside the runner container execution. Note: values under keys matching sensitive patterns are automatically masked; for sensitive credentials, passing them via `passwords` is strongly recommended."
    )
    private Property<Map<String, String>> envVars;

    @Schema(
        title = "Interactive prompt passwords for /runner/env/passwords",
        description = "Mapping of prompt regex/strings to passwords for Vault, sudo, Cisco enable secrets, etc. ansible-runner answers a prompt with the first pattern that matches it. The `vaultPassword` and `vaultIds` prompts always come first, so a broad pattern such as `^Vault password.*` never answers them. A password that renders to null fails before the run and names the prompt. All values in this map are guaranteed to be masked across all streamed logs, output log files, and packaged artifacts."
    )
    @PluginProperty(group = "connection", secret = true)
    @ToString.Exclude
    private Property<Map<String, String>> passwords;

    @Schema(
        title = "Private SSH key for device authentication",
        description = "Private SSH key securely written to /runner/env/ssh_key with 0600 file permissions and masked across all logs and artifacts."
    )
    @PluginProperty(group = "connection", secret = true)
    @ToString.Exclude
    private Property<String> sshKey;

    @Schema(
        title = "Ansible Vault password",
        description = """
            Password used to decrypt Vault-encrypted playbooks, vars files and inline `!vault` values.
            When set, `--ask-vault-pass` is added to the ansible-runner command line and the Vault prompt is answered
            through `/runner/env/passwords`, so the value never appears on the command line and is masked like `passwords`.
            It takes precedence over a `passwords` entry for the same `^Vault password:\\s*?$` prompt.
            This covers the default (unlabelled) vault. Set `vaultIds` for labelled vaults (`--vault-id`).
            Set `timeout` or `idleTimeout` on the task for Vault runs: ansible-runner waits on an unanswered prompt until the job timeout."""
    )
    @PluginProperty(group = "connection", secret = true)
    @ToString.Exclude
    private Property<String> vaultPassword;

    @Schema(
        title = "Ansible Vault passwords for labelled vaults",
        description = """
            Map of vault ID label to password, for repositories that keep separate vaults per environment or team
            (`dev`, `prod`, ...) and encrypt with `--vault-id`.
            For each label, `--vault-id <label>@prompt` is added to the ansible-runner command line and the
            `Vault password (<label>):` prompt is answered through `/runner/env/passwords`, so the password never
            appears on the command line and is masked like `passwords`.
            It takes precedence over a `passwords` entry for the same `Vault password (<label>):` prompt.
            Labels may contain only letters, digits, `_`, `.` and `-`, and cannot start with `.` or `-`.
            A password that renders blank fails before the run and names the label.
            It can be combined with `vaultPassword`, which keeps covering the default (unlabelled) vault.
            Set `timeout` or `idleTimeout` on the task for Vault runs: ansible-runner waits on an unanswered prompt until the job timeout."""
    )
    @PluginProperty(group = "connection", secret = true)
    @ToString.Exclude
    private Property<Map<String, String>> vaultIds;

    @Schema(
        title = "Ansible Vault password file or vault client script",
        description = """
            File holding the password for the default (unlabelled) vault, or an executable vault client script that prints it,
            e.g. one that fetches it from a secret manager. Accepts the same references as `extraVarsFiles`:
            a working directory path, `nsfile://` or `kestra://`.
            The file is copied to `/runner/env/vault_password` and `--vault-password-file` is added to the ansible-runner command line.
            A file whose first line starts with `#!` is treated as a script and made executable. Any other file is read as a
            plain password and is not executable, because Ansible runs a password file that has the executable bit.
            The copy is readable only by its owner (0600, or 0700 for a script), like `sshKey`, so the container must run as
            the worker's user or as root (the default image runs as root). It is deleted after the run.
            A plain password is masked like `passwords`. The output of a script cannot be masked, because it is only known
            inside the container.
            It cannot be combined with `vaultPassword`, since Ansible rejects `--ask-vault-pass` with `--vault-password-file`.
            It can be combined with `vaultIds` for labelled vaults."""
    )
    @PluginProperty(group = "connection")
    private Property<String> vaultPasswordFile;
}
