package io.kestra.storage.gcs;

import java.io.IOException;
import java.net.InetAddress;
import java.net.Proxy;
import java.net.ServerSocket;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.security.KeyPairGenerator;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import org.junit.jupiter.api.Test;

import com.google.cloud.NoCredentials;
import com.google.cloud.http.HttpTransportOptions;
import com.google.cloud.storage.BlobId;
import com.google.cloud.storage.StorageOptions;

import io.kestra.core.http.client.configurations.ProxyConfiguration;
import io.kestra.core.models.property.Property;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.*;
import static org.junit.jupiter.api.Assertions.assertThrows;

class GcsStorageProxyTest {
    private static final String NOT_FOUND = "HTTP/1.1 404 Not Found\r\nContent-Type: application/json\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{}";

    private static ProxyConfiguration proxyConfiguration(int port, String password) {
        return ProxyConfiguration.builder()
            .type(Property.ofValue(Proxy.Type.HTTP))
            .address(Property.ofValue("localhost"))
            .port(Property.ofValue(port))
            .username(Property.ofValue("kestra"))
            .password(Property.ofValue(password))
            .build();
    }

    private static GcsStorage storage(int port, String password, String serviceAccount) {
        return GcsStorage.builder()
            .bucket("bucket")
            .projectId("project")
            .serviceAccount(serviceAccount)
            .proxy(proxyConfiguration(port, password))
            .build();
    }

    private static String serviceAccountKey() throws Exception {
        var generator = KeyPairGenerator.getInstance("RSA");
        generator.initialize(2048);
        var pem = "-----BEGIN PRIVATE KEY-----\n"
            + Base64.getMimeEncoder(64, "\n".getBytes(StandardCharsets.US_ASCII)).encodeToString(generator.generateKeyPair().getPrivate().getEncoded())
            + "\n-----END PRIVATE KEY-----\n";
        return """
            {"type":"service_account","project_id":"project","private_key_id":"id","private_key":"%s","client_email":"sa@project.iam.gserviceaccount.com","client_id":"1"}
            """.formatted(pem.replace("\n", "\\n"));
    }

    @Test
    void storageCallsAuthenticateAgainstTheProxy() throws Exception {
        try (var upstream = new ServerSocket(0, 50, InetAddress.getLoopbackAddress())) {
            var upstreamThread = new Thread(() ->
            {
                try {
                    while (!upstream.isClosed()) {
                        try (var socket = upstream.accept()) {
                            socket.getInputStream().read(new byte[8192]);
                            socket.getOutputStream().write(NOT_FOUND.getBytes(StandardCharsets.ISO_8859_1));
                        }
                    }
                } catch (IOException ignored) {
                    // closed by the test
                }
            });
            upstreamThread.setDaemon(true);
            upstreamThread.start();

            try (var proxy = new TestHttpProxy("kestra", "s3cr3t", "localhost", upstream.getLocalPort())) {
                var client = GcsClientFactory.transport(GcsProxySettings.resolve(proxyConfiguration(proxy.port(), "s3cr3t")).orElseThrow());
                try {
                    var storage = StorageOptions.newBuilder()
                        .setProjectId("project")
                        .setCredentials(NoCredentials.getInstance())
                        .setHost("http://localhost:" + upstream.getLocalPort())
                        .setTransportOptions(HttpTransportOptions.newBuilder().setHttpTransportFactory(() -> client).build())
                        .build()
                        .getService();

                    // a missing object is a null Blob, so the whole 407 then authenticated round trip succeeded
                    assertThat(storage.get(BlobId.of("bucket", "missing")), is(nullValue()));
                } finally {
                    GcsClientFactory.closeQuietly(client);
                }

                var requests = proxy.requests();
                assertThat(requests.stream().anyMatch(r -> !r.authenticated()), is(true));
                assertThat(requests.stream().anyMatch(r -> r.authenticated() && "GET".equals(r.method())), is(true));
            }
        }
    }

    @Test
    void tokenRefreshGoesThroughTheProxy() throws Exception {
        try (var proxy = new TestHttpProxy("kestra", "s3cr3t", "localhost", 1)) {
            var gcs = storage(proxy.port(), "s3cr3t", serviceAccountKey());
            gcs.init();
            try {
                assertThrows(Exception.class, () -> gcs.getInstanceResource(null, URI.create("/missing")));
            } finally {
                gcs.close();
            }

            var requests = proxy.requests();
            assertThat(requests.stream().anyMatch(r -> "CONNECT".equals(r.method()) && r.target().startsWith("oauth2.googleapis.com:443") && !r.authenticated()), is(true));
            assertThat(requests.stream().anyMatch(r -> "CONNECT".equals(r.method()) && r.target().startsWith("oauth2.googleapis.com:443") && r.authenticated()), is(true));
        }
    }

    @Test
    void wrongPasswordFailsWithoutLeakingCredentials() throws Exception {
        try (var proxy = new TestHttpProxy("kestra", "s3cr3t", "localhost", 1)) {
            var gcs = storage(proxy.port(), "wr0ng-p4ss", serviceAccountKey());
            gcs.init();
            try {
                var e = assertThrows(Exception.class, () -> gcs.getInstanceResource(null, URI.create("/missing")));
                var leaked = String.valueOf(e) + Arrays.toString(e.getStackTrace());
                var base64 = Base64.getEncoder().encodeToString("kestra:wr0ng-p4ss".getBytes(StandardCharsets.UTF_8));
                assertThat(leaked, not(containsString("wr0ng-p4ss")));
                assertThat(leaked, not(containsString("kestra:")));
                assertThat(leaked, not(containsString(base64)));
                assertThat(leaked, not(containsString("Basic " + base64)));
            } finally {
                gcs.close();
            }

            assertThat(proxy.requests().stream().noneMatch(TestHttpProxy.Request::authenticated), is(true));
        }
    }

    @Test
    void closeIsIdempotent() throws Exception {
        var gcs = storage(3128, "s3cr3t", serviceAccountKey());
        gcs.init();
        gcs.close();
        gcs.close();
    }

    @Test
    void createWiresTheProxiedTransportIntoTheStorage() throws Exception {
        var client = GcsClientFactory.create(storage(3128, "s3cr3t", serviceAccountKey()));
        try {
            var options = (HttpTransportOptions) client.storage().getOptions().getTransportOptions();

            assertThat(client.transport(), is(notNullValue()));
            assertThat(options.getHttpTransportFactory().create(), is(sameInstance(client.transport())));
        } finally {
            client.storage().close();
            GcsClientFactory.closeQuietly(client.transport());
        }
    }

    @Test
    void connectionsPerRouteAreNotCappedAtTheApacheDefault() throws Exception {
        var concurrent = 25;
        var arrived = new CountDownLatch(concurrent);
        var upstreamPool = Executors.newCachedThreadPool();
        var callers = Executors.newFixedThreadPool(concurrent);
        try (var upstream = new ServerSocket(0, 100, InetAddress.getLoopbackAddress())) {
            upstreamPool.submit(() ->
            {
                while (!upstream.isClosed()) {
                    var socket = upstream.accept();
                    upstreamPool.submit(() ->
                    {
                        try (socket) {
                            socket.getInputStream().read(new byte[8192]);
                            arrived.countDown();
                            // hold every response until all the connections are open at the same time
                            arrived.await(10, TimeUnit.SECONDS);
                            socket.getOutputStream().write(NOT_FOUND.getBytes(StandardCharsets.ISO_8859_1));
                        } catch (Exception ignored) {
                            // closed by the test
                        }
                        return null;
                    });
                }
                return null;
            });

            try (var proxy = new TestHttpProxy("kestra", "s3cr3t", "localhost", upstream.getLocalPort())) {
                var transport = GcsClientFactory.transport(GcsProxySettings.resolve(proxyConfiguration(proxy.port(), "s3cr3t")).orElseThrow());
                try {
                    var storage = StorageOptions.newBuilder()
                        .setProjectId("project")
                        .setCredentials(NoCredentials.getInstance())
                        .setHost("http://localhost:" + upstream.getLocalPort())
                        .setTransportOptions(HttpTransportOptions.newBuilder().setHttpTransportFactory(() -> transport).build())
                        .build()
                        .getService();

                    var calls = new ArrayList<Future<?>>();
                    for (var i = 0; i < concurrent; i++) {
                        calls.add(callers.submit(() -> storage.get(BlobId.of("bucket", "missing"))));
                    }

                    assertThat(arrived.await(10, TimeUnit.SECONDS), is(true));
                    for (var call : calls) {
                        call.get(10, TimeUnit.SECONDS);
                    }
                } finally {
                    GcsClientFactory.closeQuietly(transport);
                }
            }
        } finally {
            callers.shutdownNow();
            upstreamPool.shutdownNow();
        }
    }
}
