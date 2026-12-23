package io.kestra.plugin.ansible.runner;

import java.util.Map;

import org.junit.jupiter.api.Test;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.is;

class SecretMaskerTest {

    @Test
    void testDoesNotMaskHostKeyCheckingOrValidateCerts() {
        SecretMasker masker = new SecretMasker();
        Map<String, Object> envVars = Map.of(
            "ANSIBLE_HOST_KEY_CHECKING", "False",
            "validate_certs", true,
            "another_setting", false
        );
        masker.addSensitiveValues(envVars);

        String sampleLog = "Host key checking is False, validate_certs is true, and changed is false";
        assertThat(masker.mask(sampleLog), is(sampleLog));
    }

    @Test
    void testMasksRealSensitiveKeys() {
        SecretMasker masker = new SecretMasker();
        Map<String, Object> envVars = Map.of(
            "vault_password", "mySuperSecret123",
            "api_key", "secret-token-value",
            "ssh_private_key", "ssh-rsa-dummy-private-key-data"
        );
        masker.addSensitiveValues(envVars);

        String sampleLog = "Using password mySuperSecret123 and token secret-token-value with key ssh-rsa-dummy-private-key-data";
        String masked = masker.mask(sampleLog);

        assertThat(masked, is("Using password *** and token *** with key ***"));
    }

    @Test
    void testSkipsShortStringsAndNumbers() {
        SecretMasker masker = new SecretMasker();
        Map<String, Object> envVars = Map.of(
            "vault_password", "123",
            "api_key_port", 8080
        );
        masker.addSensitiveValues(envVars);

        String sampleLog = "Port 8080 and pin 123";
        assertThat(masker.mask(sampleLog), is(sampleLog));
    }

    @Test
    void testMasksLongNumericSecret() {
        var masker = new SecretMasker();
        masker.addSensitiveValues(Map.of("vault_password", 84736251, "api_key_port", 8080));

        assertThat(masker.mask("pwd 84736251 port 8080"), is("pwd *** port 8080"));
    }

    @Test
    void testMaskMapRecursivelyMasksSecretsAndPreservesTypes() {
        var masker = new SecretMasker();
        masker.add("super-secret-token");
        masker.addSensitiveValues(Map.of("vault_password", 84736251));

        var nested = new java.util.LinkedHashMap<String, Object>();
        nested.put("note", "Bearer super-secret-token");
        nested.put("nullable", null);
        nested.put("pin", 84736251);
        nested.put("port", 8080);

        var input = new java.util.LinkedHashMap<String, Object>();
        input.put("version", "2.4.1");
        input.put("enabled", true);
        input.put("count", 3);
        input.put("items", java.util.List.of("ok", "leak=super-secret-token", 42));
        input.put("nested", nested);

        var masked = masker.maskMap(input);

        assertThat(masked.get("version"), is("2.4.1"));
        assertThat(masked.get("enabled"), is(true));
        assertThat(masked.get("count"), is(3));
        assertThat(masked.get("items"), is(java.util.List.of("ok", "leak=***", 42)));

        @SuppressWarnings("unchecked")
        var maskedNested = (Map<String, Object>) masked.get("nested");
        assertThat(maskedNested.get("note"), is("Bearer ***"));
        assertThat(maskedNested.containsKey("nullable"), is(true));
        assertThat(maskedNested.get("nullable"), is((Object) null));
        assertThat(maskedNested.get("pin"), is("***"));
        assertThat(maskedNested.get("port"), is(8080));
    }
}
