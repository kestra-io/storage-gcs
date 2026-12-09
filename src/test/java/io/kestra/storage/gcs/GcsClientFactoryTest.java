package io.kestra.storage.gcs;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;

import org.junit.jupiter.api.Test;

import com.google.auth.ServiceAccountSigner;
import com.google.auth.oauth2.GoogleCredentials;
import com.google.cloud.storage.StorageOptions;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.is;

class GcsClientFactoryTest {
    private static final String SERVICE_ACCOUNT = "storage-gcs-unit-test@kestra-dev.iam.gserviceaccount.com";

    @Test
    void shouldSignAsTheImpersonatedServiceAccountGivenFederatedCredentials() throws IOException {
        var options = options(federated("""
            "service_account_impersonation_url": "https://iamcredentials.googleapis.com/v1/projects/-/serviceAccounts/%s:generateAccessToken",
            """.formatted(SERVICE_ACCOUNT)));

        var signer = GcsClientFactory.federatedSigner(options);

        assertThat(signer.map(ServiceAccountSigner::getAccount).orElse(null), is(SERVICE_ACCOUNT));
    }

    @Test
    void shouldHaveNoSignerGivenFederatedCredentialsWithoutAServiceAccount() throws IOException {
        assertThat(GcsClientFactory.federatedSigner(options(federated(""))).isEmpty(), is(true));
    }

    private static StorageOptions options(GoogleCredentials credentials) {
        return StorageOptions.newBuilder().setCredentials(credentials).setProjectId("kestra-dev").build();
    }

    private static GoogleCredentials federated(String impersonation) throws IOException {
        var json = """
            {
              "type": "external_account",
              "audience": "//iam.googleapis.com/projects/956000344026/locations/global/workloadIdentityPools/github/providers/github",
              "subject_token_type": "urn:ietf:params:oauth:token-type:jwt",
              "token_url": "https://sts.googleapis.com/v1/token",
              %s
              "credential_source": {"file": "/dev/null"}
            }
            """.formatted(impersonation);
        return GoogleCredentials.fromStream(new ByteArrayInputStream(json.getBytes(StandardCharsets.UTF_8)));
    }
}
