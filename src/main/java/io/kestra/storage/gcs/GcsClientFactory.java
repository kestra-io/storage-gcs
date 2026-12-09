package io.kestra.storage.gcs;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.util.List;
import java.util.Optional;

import org.apache.http.HttpHost;
import org.apache.http.auth.AuthScope;
import org.apache.http.auth.UsernamePasswordCredentials;
import org.apache.http.impl.client.BasicCredentialsProvider;

import com.google.api.client.http.apache.v2.ApacheHttpTransport;
import com.google.auth.ServiceAccountSigner;
import com.google.auth.http.HttpTransportFactory;
import com.google.auth.oauth2.ExternalAccountCredentials;
import com.google.auth.oauth2.GoogleCredentials;
import com.google.auth.oauth2.ImpersonatedCredentials;
import com.google.auth.oauth2.ServiceAccountCredentials;
import com.google.cloud.http.HttpTransportOptions;
import com.google.cloud.storage.Storage;
import com.google.cloud.storage.StorageOptions;

import lombok.SneakyThrows;

public class GcsClientFactory {
    // Apache caps a route at 20 connections by default, and every proxied call shares one route.
    private static final int MAX_PROXY_CONNECTIONS = 500;
    private static final List<String> CLOUD_PLATFORM_SCOPE = List.of("https://www.googleapis.com/auth/cloud-platform");
    private static final int IMPERSONATED_TOKEN_LIFETIME_SECONDS = 3600;

    /**
     * A storage client with the proxied transport it owns, if any. The transport must be closed with the client.
     */
    record Client(Storage storage, ApacheHttpTransport transport) {
    }

    @SneakyThrows
    protected static GoogleCredentials credentials(final GcsConfig config) {
        return credentials(config, null);
    }

    @SneakyThrows
    static GoogleCredentials credentials(final GcsConfig config, final HttpTransportFactory transportFactory) {
        if (config.getServiceAccount() != null) {
            var stream = new ByteArrayInputStream(config.getServiceAccount().getBytes());
            return transportFactory == null
                ? ServiceAccountCredentials.fromStream(stream)
                : ServiceAccountCredentials.fromStream(stream, transportFactory);
        }

        return transportFactory == null
            ? GoogleCredentials.getApplicationDefault()
            : GoogleCredentials.getApplicationDefault(transportFactory);
    }

    /**
     * A signer for workload identity federation credentials that impersonate a service account, which hold no key and
     * cannot sign URLs themselves. It signs through the IAM API with those credentials, so it needs
     * {@code iam.serviceAccounts.signBlob} on the service account, and only for presigning.
     */
    static Optional<ServiceAccountSigner> federatedSigner(final StorageOptions options) {
        if (!(options.getCredentials() instanceof ExternalAccountCredentials external) || external.getServiceAccountEmail() == null) {
            return Optional.empty();
        }

        var transportFactory = options.getTransportOptions() instanceof HttpTransportOptions http ? http.getHttpTransportFactory() : null;
        return Optional.of(ImpersonatedCredentials.create(
            external,
            external.getServiceAccountEmail(),
            null,
            CLOUD_PLATFORM_SCOPE,
            IMPERSONATED_TOKEN_LIFETIME_SECONDS,
            transportFactory
        ));
    }

    static ApacheHttpTransport transport(final GcsProxySettings proxy) {
        var proxyHost = new HttpHost(proxy.host(), proxy.port());
        var builder = ApacheHttpTransport.newDefaultHttpClientBuilder()
            // setProxy would be ignored: the default builder already sets a SystemDefaultRoutePlanner
            .setRoutePlanner(new MetadataBypassRoutePlanner(proxyHost))
            .setMaxConnPerRoute(MAX_PROXY_CONNECTIONS)
            .setMaxConnTotal(MAX_PROXY_CONNECTIONS);

        if (proxy.hasCredentials()) {
            var provider = new BasicCredentialsProvider();
            provider.setCredentials(
                new AuthScope(proxy.host(), proxy.port()),
                new UsernamePasswordCredentials(proxy.username(), proxy.password())
            );
            builder.setDefaultCredentialsProvider(provider);
        }

        return new ApacheHttpTransport(builder.build());
    }

    public static Storage of(final GcsConfig config) {
        return create(config).storage();
    }

    static Client create(final GcsConfig config) {
        var proxy = GcsProxySettings.resolve(config.getProxy());
        if (proxy.isEmpty()) {
            return new Client(
                StorageOptions
                    .newBuilder()
                    .setCredentials(credentials(config))
                    .setProjectId(config.getProjectId())
                    .build()
                    .getService(),
                null
            );
        }

        var transport = transport(proxy.get());
        HttpTransportFactory factory = () -> transport;
        try {
            var storage = StorageOptions
                .newBuilder()
                .setCredentials(credentials(config, factory))
                .setProjectId(config.getProjectId())
                .setTransportOptions(HttpTransportOptions.newBuilder().setHttpTransportFactory(factory).build())
                .build()
                .getService();
            return new Client(storage, transport);
        } catch (Exception e) {
            closeQuietly(transport);
            throw e;
        }
    }

    static void closeQuietly(ApacheHttpTransport transport) {
        try {
            transport.shutdown();
        } catch (IOException ignored) {
            // nothing to recover when shutting down
        }
    }
}
