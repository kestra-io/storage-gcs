package io.kestra.storage.gcs;

import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.IntUnaryOperator;
import java.util.regex.Pattern;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import com.google.cloud.NoCredentials;
import com.google.cloud.storage.StorageException;
import com.google.cloud.storage.StorageOptions;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.*;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * Runs a real GCS client against a loopback stub that answers the object listing and the JSON batch endpoint
 * (multipart/mixed, one part per delete) so per-object statuses can be scripted.
 */
class GcsBatchDeleteRetryTest {
    private static final String INTERNAL_ERROR = "We encountered an internal error. Please try again.";
    private static final int OBJECTS = 20;
    private static final String PREFIX = "main/company/team/my-flow/executions/abc123/";
    private static final URI EXECUTION_PREFIX = URI.create("kestra:///company/team/my-flow/executions/abc123/");
    private static final Pattern PART = Pattern.compile("Content-ID:\\s*<?([^>\\s]*)>?.*?DELETE\\s+\\S*?/o/([^?\\s]+)", Pattern.DOTALL | Pattern.CASE_INSENSITIVE);

    /** Status that makes the stub leave the part out of an otherwise successful batch response. */
    private static final int OMIT_PART = -1;

    /** Decides the HTTP status of one delete part, given the 1-based batch call number and the object name. */
    private interface PartStatus {
        int of(int call, String name);
    }

    private HttpServer server;
    private int objects = OBJECTS;
    private final AtomicInteger batchCalls = new AtomicInteger();
    private final List<List<String>> batchedNames = new CopyOnWriteArrayList<>();

    @AfterEach
    void stop() {
        if (server != null) {
            server.stop(0);
        }
    }

    private static String file(int i) {
        return PREFIX + "file-" + i + ".ion";
    }

    @Test
    void transientPerObjectError_isRetriedOnlyForFailedObject() throws Exception {
        var gcs = start((call, name) -> call == 1 && name.equals(file(3)) ? 500 : 204, call -> 0);

        var deleted = gcs.deleteByPrefix("main", "company.team", EXECUTION_PREFIX);

        assertThat(deleted, hasSize(OBJECTS));
        assertThat(batchCalls.get(), is(2));
        assertThat(batchedNames.get(0), hasSize(OBJECTS));
        assertThat(batchedNames.get(1), contains(file(3)));
    }

    @Test
    void persistentTransientError_failsAfterMaxAttemptsNamingObject() throws Exception {
        var gcs = start((call, name) -> name.equals(file(3)) ? 500 : 204, call -> 0);

        var e = assertThrows(IOException.class, () -> gcs.deleteByPrefix("main", "company.team", EXECUTION_PREFIX));

        assertThat(e.getMessage(), containsString("file-3.ion"));
        assertThat(e.getMessage(), containsString("1 object(s)"));
        assertThat(e.getCause(), instanceOf(StorageException.class));
        assertThat(e.getCause().getMessage(), containsString(INTERNAL_ERROR));
        assertThat(batchCalls.get(), is(5));
    }

    @Test
    void nonRetryableError_failsWithoutRetry() throws Exception {
        var gcs = start((call, name) -> name.equals(file(3)) ? 403 : 204, call -> 0);

        var e = assertThrows(IOException.class, () -> gcs.deleteByPrefix("main", "company.team", EXECUTION_PREFIX));

        assertThat(e.getMessage(), containsString("file-3.ion"));
        assertThat(((StorageException) e.getCause()).getCode(), is(403));
        assertThat(batchCalls.get(), is(1));
    }

    @Test
    void notFound_keepsReportingNotDeleted() throws Exception {
        var gcs = start((call, name) -> name.equals(file(3)) ? 404 : 204, call -> 0);

        var e = assertThrows(IOException.class, () -> gcs.deleteByPrefix("main", "company.team", EXECUTION_PREFIX));

        assertThat(e.getMessage(), containsString("failed on ["));
        assertThat(e.getMessage(), containsString("file-3.ion"));
        assertThat(batchCalls.get(), is(1));
    }

    @Test
    void notFoundOnRetryAfterTransientError_countsAsDeleted() throws Exception {
        var gcs = start((call, name) -> name.equals(file(3)) ? (call == 1 ? 500 : 404) : 204, call -> 0);

        var deleted = gcs.deleteByPrefix("main", "company.team", EXECUTION_PREFIX);

        assertThat(deleted, hasSize(OBJECTS));
        assertThat(batchCalls.get(), is(2));
    }

    @Test
    void wholeBatchFailure_isRetried() throws Exception {
        var gcs = start((call, name) -> 204, call -> 500);

        var e = assertThrows(IOException.class, () -> gcs.deleteByPrefix("main", "company.team", EXECUTION_PREFIX));

        assertThat(e.getMessage(), containsString("20 object(s)"));
        assertThat(e.getMessage(), containsString("5 attempt(s)"));
        assertThat(((StorageException) e.getCause()).getCode(), is(500));
        assertThat(batchCalls.get(), is(5));
    }

    @Test
    void mixedFatalAndTransientErrors_reportsFatalCauseAndRetriesOnlyTransient() throws Exception {
        var gcs = start((call, name) -> name.equals(file(3)) ? 403 : (call == 1 && name.equals(file(5)) ? 503 : 204), call -> 0);

        var e = assertThrows(IOException.class, () -> gcs.deleteByPrefix("main", "company.team", EXECUTION_PREFIX));

        assertThat(e.getMessage(), containsString("file-3.ion"));
        assertThat(e.getMessage(), not(containsString("file-5.ion")));
        assertThat(e.getMessage(), containsString("1 object(s)"));
        assertThat(((StorageException) e.getCause()).getCode(), is(403));
        assertThat(batchCalls.get(), is(2));
        assertThat(batchedNames.get(1), contains(file(5)));
    }

    @Test
    void wholeBatchFailureOnce_thenSuccess() throws Exception {
        var gcs = start((call, name) -> 204, call -> call == 1 ? 500 : 0);

        var deleted = gcs.deleteByPrefix("main", "company.team", EXECUTION_PREFIX);

        assertThat(deleted, hasSize(OBJECTS));
        assertThat(batchCalls.get(), is(2));
        assertThat(batchedNames, hasSize(1));
        assertThat(batchedNames.get(0), hasSize(OBJECTS));
    }

    @Test
    void nonRetryableWholeBatchFailure_failsWithoutRetry() throws Exception {
        var gcs = start((call, name) -> 204, call -> 403);

        var e = assertThrows(IOException.class, () -> gcs.deleteByPrefix("main", "company.team", EXECUTION_PREFIX));

        assertThat(e.getMessage(), containsString("storage.objects.delete"));
        assertThat(((StorageException) e.getCause()).getCode(), is(403));
        assertThat(batchCalls.get(), is(1));
    }

    @Test
    void lateSubBatchFailure_resendsOnlyNotCompletedObjects() throws Exception {
        objects = 250;
        // the SDK sends 3 sequential sub-batches (100, 100, 50); the third one fails as a whole on its first try
        var gcs = start((call, name) -> 204, call -> call == 3 ? 500 : 0);

        var deleted = gcs.deleteByPrefix("main", "company.team", EXECUTION_PREFIX);

        assertThat(deleted, hasSize(250));
        assertThat(batchCalls.get(), is(4));
        assertThat(batchedNames.stream().map(List::size).toList(), contains(100, 100, 50));
        assertThat(batchedNames.get(2), hasItem(file(249)));
        assertThat(batchedNames.get(2), not(hasItem(file(0))));
    }

    @Test
    void missingPartInSuccessfulResponse_isRetried() throws Exception {
        // the SDK matches response parts to requests by position, so only a trailing part can go missing cleanly
        var gcs = start((call, name) -> call == 1 && name.equals(file(OBJECTS - 1)) ? OMIT_PART : 204, call -> 0);

        var deleted = gcs.deleteByPrefix("main", "company.team", EXECUTION_PREFIX);

        assertThat(deleted, hasSize(OBJECTS));
        assertThat(batchCalls.get(), is(2));
        assertThat(batchedNames.get(1), contains(file(OBJECTS - 1)));
    }

    @Test
    void scatteredTransientErrorsThatMakeProgress_doNotExhaustAttempts() throws Exception {
        // file-i succeeds on call i+1, so each of the 7 rounds settles one more object (more rounds than max attempts)
        var gcs = start((call, name) -> {
            var index = Integer.parseInt(name.substring(name.lastIndexOf('-') + 1, name.indexOf(".ion")));
            return index < 7 && index >= call ? 503 : 204;
        }, call -> 0);

        var deleted = gcs.deleteByPrefix("main", "company.team", EXECUTION_PREFIX);

        assertThat(deleted, hasSize(OBJECTS));
        assertThat(batchCalls.get(), is(7));
    }

    @Test
    void purgeByLastModified_retriesTransientPerObjectError() throws Exception {
        var gcs = start((call, name) -> call == 1 && name.equals(file(7)) ? 500 : 204, call -> 0);

        var purged = gcs.purgeByLastModified(
            "main", "company.team", EXECUTION_PREFIX,
            Instant.parse("2025-01-01T00:00:00Z"), Instant.parse("2027-01-01T00:00:00Z"), false
        );

        assertThat(purged, hasSize(OBJECTS));
        assertThat(batchCalls.get(), is(2));
        assertThat(batchedNames.get(1), contains(file(7)));
    }

    /** {@code wholeBatchStatus} maps a batch call number to an HTTP error failing the whole batch, or 0 to process it. */
    private GcsStorage start(PartStatus status, IntUnaryOperator wholeBatchStatus) throws IOException {
        server = HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
        server.createContext("/", exchange -> {
            try {
                handle(exchange, status, wholeBatchStatus);
            } catch (Exception e) {
                exchange.sendResponseHeaders(599, -1);
            } finally {
                exchange.close();
            }
        });
        server.start();

        var storage = StorageOptions.newBuilder()
            .setProjectId("project")
            .setCredentials(NoCredentials.getInstance())
            .setHost("http://" + server.getAddress().getHostString() + ":" + server.getAddress().getPort())
            .build()
            .getService();

        return GcsStorage.builder().bucket("bucket").storage(storage).build();
    }

    private void handle(HttpExchange exchange, PartStatus status, IntUnaryOperator wholeBatchStatus) throws IOException {
        var method = exchange.getRequestMethod();
        var path = exchange.getRequestURI().getPath();
        var body = new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.ISO_8859_1);

        if ("GET".equals(method) && path.equals("/storage/v1/b/bucket/o")) {
            var items = new StringBuilder();
            for (var i = 0; i < objects; i++) {
                if (i > 0) {
                    items.append(',');
                }
                items.append("{\"kind\":\"storage#object\",\"bucket\":\"bucket\",\"name\":\"").append(file(i))
                    .append("\",\"generation\":\"1\",\"updated\":\"2026-01-01T00:00:00.000Z\"}");
            }
            send(exchange, 200, "application/json", "{\"kind\":\"storage#objects\",\"items\":[" + items + "]}");
            return;
        }

        if ("POST".equals(method) && path.startsWith("/batch")) {
            var call = batchCalls.incrementAndGet();
            var wholeBatch = wholeBatchStatus.applyAsInt(call);
            if (wholeBatch != 0) {
                send(exchange, wholeBatch, "application/json", error(wholeBatch));
                return;
            }

            var names = new ArrayList<String>();
            var resp = new StringBuilder();
            var matcher = PART.matcher(body);
            while (matcher.find()) {
                var name = URLDecoder.decode(matcher.group(2), StandardCharsets.UTF_8);
                names.add(name);
                resp.append("--batch_stub\r\nContent-Type: application/http\r\nContent-ID: <response-").append(matcher.group(1)).append(">\r\n\r\n");
                var code = status.of(call, name);
                if (code == OMIT_PART) {
                    // drop the part header written above
                    resp.setLength(resp.lastIndexOf("--batch_stub"));
                } else if (code == 204) {
                    resp.append("HTTP/1.1 204 No Content\r\nContent-Length: 0\r\n\r\n");
                } else {
                    var err = error(code);
                    resp.append("HTTP/1.1 ").append(code).append(" Error\r\nContent-Type: application/json; charset=UTF-8\r\nContent-Length: ")
                        .append(err.length()).append("\r\n\r\n").append(err).append("\r\n");
                }
            }
            resp.append("--batch_stub--\r\n");
            batchedNames.add(names);
            send(exchange, 200, "multipart/mixed; boundary=batch_stub", resp.toString());
            return;
        }

        send(exchange, 404, "application/json", "{}");
    }

    private static String error(int code) {
        return "{\"error\":{\"code\":" + code + ",\"message\":\"" + INTERNAL_ERROR + "\",\"errors\":[{\"message\":\"" + INTERNAL_ERROR
            + "\",\"domain\":\"global\",\"reason\":\"backendError\"}]}}";
    }

    private static void send(HttpExchange exchange, int status, String contentType, String body) throws IOException {
        var bytes = body.getBytes(StandardCharsets.ISO_8859_1);
        exchange.getResponseHeaders().add("Content-Type", contentType);
        exchange.sendResponseHeaders(status, bytes.length);
        exchange.getResponseBody().write(bytes);
    }
}
