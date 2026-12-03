package io.kestra.storage.gcs;

import java.io.ByteArrayInputStream;
import java.io.IOException;

import org.apache.http.HttpHost;
import org.apache.http.auth.AuthScope;
import org.apache.http.auth.UsernamePasswordCredentials;
import org.apache.http.impl.client.BasicCredentialsProvider;

import com.google.api.client.http.apache.v2.ApacheHttpTransport;
import com.google.auth.http.HttpTransportFactory;
import com.google.auth.oauth2.GoogleCredentials;
import com.google.auth.oauth2.ServiceAccountCredentials;
import com.google.cloud.http.HttpTransportOptions;
import com.google.cloud.storage.Storage;
import com.google.cloud.storage.StorageOptions;

import lombok.SneakyThrows;

public class GcsClientFactory {
    // The default Apache builder caps a route at 20 connections with no wait timeout, and behind a proxy every call
    // shares one route: 20 open object readers would block all other storage calls. NetHttpTransport has no such cap.
    private static final int MAX_PROXY_CONNECTIONS = 500;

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

    @SneakyThrows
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
