package io.kestra.storage.gcs;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;

import org.junit.jupiter.api.Test;

import com.google.auth.ServiceAccountSigner;
import com.google.auth.oauth2.GoogleCredentials;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.sameInstance;

class GcsClientFactoryTest {
    private static final String SERVICE_ACCOUNT = "storage-gcs-unit-test@kestra-dev.iam.gserviceaccount.com";

    @Test
    void shouldSignAsTheImpersonatedServiceAccountGivenFederatedCredentials() throws IOException {
        var federated = federated("""
            "service_account_impersonation_url": "https://iamcredentials.googleapis.com/v1/projects/-/serviceAccounts/%s:generateAccessToken",
            """.formatted(SERVICE_ACCOUNT));

        var credentials = GcsClientFactory.signing(federated, null);

        assertThat(credentials, instanceOf(ServiceAccountSigner.class));
        assertThat(((ServiceAccountSigner) credentials).getAccount(), is(SERVICE_ACCOUNT));
    }

    @Test
    void shouldKeepFederatedCredentialsWithoutAServiceAccount() throws IOException {
        var federated = federated("");

        assertThat(GcsClientFactory.signing(federated, null), sameInstance(federated));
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
