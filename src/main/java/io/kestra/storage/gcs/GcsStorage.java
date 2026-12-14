package io.kestra.storage.gcs;

import java.io.File;
import java.io.FileNotFoundException;
import java.io.IOException;
import java.io.InputStream;
import java.net.URI;
import java.net.URISyntaxException;
import java.nio.ByteBuffer;
import java.nio.channels.Channels;
import java.nio.channels.ReadableByteChannel;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.util.*;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.google.api.client.http.apache.v2.ApacheHttpTransport;
import com.google.api.gax.paging.Page;
import com.google.auth.ServiceAccountSigner;
import com.google.cloud.WriteChannel;
import com.google.cloud.storage.*;

import io.kestra.core.http.client.configurations.ProxyConfiguration;
import io.kestra.core.models.annotations.Plugin;
import io.kestra.core.models.annotations.PluginProperty;
import io.kestra.core.storages.FileAttributes;
import io.kestra.core.storages.PresignRequest;
import io.kestra.core.storages.PresignableStorage;
import io.kestra.core.storages.PresignedRequest;
import io.kestra.core.storages.StorageInterface;
import io.kestra.core.storages.StorageObject;

import io.swagger.v3.oas.annotations.Hidden;
import jakarta.annotation.Nullable;
import lombok.AccessLevel;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.extern.jackson.Jacksonized;

import static io.kestra.core.utils.Rethrow.throwFunction;

@AllArgsConstructor
@NoArgsConstructor
@Builder
@Jacksonized
@Getter
@Plugin
@Plugin.Id("gcs")
public class GcsStorage implements StorageInterface, PresignableStorage, GcsConfig {
    private static final Logger log = LoggerFactory.getLogger(GcsStorage.class);

    // GCS batch requests are limited to 100 operations per submit call.
    private static final int BATCH_DELETE_LIMIT = 100;

    // The GCS JSON batch endpoint intermittently returns transient "server(s) are not
    // responding" errors that the client does not retry on its own. Re-submit a fresh
    // batch with a short backoff to absorb those before failing.
    private static final int BATCH_SUBMIT_MAX_ATTEMPTS = 5;
    private static final int MAX_FAILED_URIS_IN_MESSAGE = 10;

    // Exponential backoff with jitter: 500ms, 1s, 2s, 4s between the 5 attempts (each delay is jittered to 50-100%).
    private static final long RETRY_BACKOFF_BASE_MS = 500;

    private static final Duration MAX_SIGNED_URL_TTL = Duration.ofDays(7);
    private static final String CANNOT_SIGN_MESSAGE = "The GCS credentials of bucket '%s' cannot sign URLs. Configure a service account key, or grant 'iam.serviceAccounts.signBlob' to the service account of the default credentials.";
    private static final String METADATA_HEADER_PREFIX = "x-goog-meta-";

    private String bucket;

    private String path;

    @PluginProperty(secret = true)
    private String serviceAccount;

    private String projectId;

    private ProxyConfiguration proxy;

    @Hidden
    @Getter(AccessLevel.PRIVATE)
    private Storage storage;

    @Hidden
    @Getter(AccessLevel.PRIVATE)
    private ApacheHttpTransport transport;

    /** {@inheritDoc} **/
    @Override
    public void init() {
        var client = GcsClientFactory.create(this);
        this.storage = client.storage();
        this.transport = client.transport();
    }

    /** {@inheritDoc} **/
    @Override
    public void close() {
        if (this.storage != null) {
            try {
                this.storage.close();
            } catch (Exception e) {
                log.warn("Failed to close GcsStorage", e);
            }
        }
        if (this.transport != null) {
            GcsClientFactory.closeQuietly(this.transport);
        }
    }

    @Override
    public String getPath(String tenantId, URI uri) {
        String basePath = StorageInterface.super.getPath(tenantId, uri);
        if (path == null) {
            return basePath;
        }
        return path + (path.endsWith("/") ? basePath : "/" + basePath);
    }

    private BlobId blob(String tenantId, URI uri) {
        String path = getPath(tenantId, uri);
        return blob(path);
    }

    private BlobId blob(URI uri) {
        return blob(getPath(uri));
    }

    private BlobId blob(String path) {
        return BlobId.of(bucket, path);
    }

    @Override
    public InputStream get(String tenantId, @Nullable String namespace, URI uri) throws IOException {
        return getWithMetadata(tenantId, namespace, uri).inputStream();
    }

    @Override
    public InputStream getInstanceResource(@Nullable String namespace, URI uri) throws IOException {
        return getFromBlobId(uri, blob(uri)).inputStream();
    }

    @Override
    public StorageObject getWithMetadata(String tenantId, @Nullable String namespace, URI uri) throws IOException {
        BlobId blobId = this.blob(tenantId, pathUri(uri.getPath()));
        return getFromBlobId(uri, blobId);
    }

    private StorageObject getFromBlobId(URI uri, BlobId blobId) throws IOException {
        try {
            Blob blob = this.storage.get(blobId);

            if (blob == null) {
                throw new FileNotFoundException(uri + " (File not found)");
            }

            ReadableByteChannel reader = blob.reader();
            return new StorageObject(blob.getMetadata(), Channels.newInputStream(reader));
        } catch (StorageException e) {
            throw new IOException(e);
        }
    }

    @Override
    public List<URI> allByPrefix(String tenantId, @Nullable String namespace, URI prefix, boolean includeDirectories) {
        String path = getPath(tenantId, prefix);
        return blobsForPrefix(path, true, includeDirectories)
            .map(BlobInfo::getName)
            .map(blobPath -> createUri(prefix.getPath() + blobPath.substring(path.length())))
            .toList();
    }

    @Override
    public List<FileAttributes> list(String tenantId, @Nullable String namespace, URI uri) throws IOException {
        String path = getPath(tenantId, uri);
        String prefix = (path.endsWith("/")) ? path : path + "/";

        List<FileAttributes> list = blobsForPrefix(prefix, false, true)
            .map(throwFunction(this::getGcsFileAttributes))
            .toList();
        if (list.isEmpty()) {
            // this will throw FileNotFound if there is no directory
            this.getAttributes(tenantId, namespace, uri);
        }
        return list;
    }

    @Override
    public List<FileAttributes> listInstanceResource(@Nullable String namespace, URI uri) throws IOException {
        String path = getPath(uri);
        String prefix = (path.endsWith("/")) ? path : path + "/";
        //in case uri is null, we need to search in the root ("")
        prefix = prefix.equals("/") ? "" : prefix;

        List<FileAttributes> list = blobsForPrefix(prefix, false, true)
            .map(throwFunction(this::getGcsFileAttributes))
            .toList();
        if (list.isEmpty()) {
            // this will throw FileNotFound if there is no directory
            this.getAttributes(uri, path);
        }
        return list;
    }

    private Stream<Blob> blobsForPrefix(String prefix, boolean recursive, boolean includeDirectories) {
        Storage.BlobListOption[] blobListOptions = Stream.concat(
            Stream.of(Storage.BlobListOption.prefix(prefix)),
            recursive ? Stream.empty() : Stream.of(Storage.BlobListOption.currentDirectory())
        ).toArray(Storage.BlobListOption[]::new);
        Page<Blob> blobs = this.storage.list(bucket, blobListOptions);
        return blobs.streamAll()
            .filter(blob ->
            {
                String key = blob.getName().substring(prefix.length());
                // Remove recursive result and requested dir
                return !key.isEmpty()
                    && !Objects.equals(key, prefix)
                    && !key.equals("/")
                    && (recursive || Path.of(key).getParent() == null)
                    && (includeDirectories || !key.endsWith("/"));
            });
    }

    @Override
    public boolean exists(String tenantId, @Nullable String namespace, URI uri) {
        BlobId blobId = this.blob(tenantId, pathUri(uri.getPath()));
        return exists(blobId);
    }

    @Override
    public boolean existsInstanceResource(@Nullable String namespace, URI uri) {
        BlobId blobId = this.blob(pathUri(uri.getPath()));
        return exists(blobId);
    }

    private boolean exists(BlobId blobId) {
        try {
            Blob blob = this.storage.get(blobId);
            return blob != null && blob.exists();
        } catch (StorageException e) {
            return false;
        }
    }

    @Override
    public FileAttributes getAttributes(String tenantId, @Nullable String namespace, URI uri) throws IOException {
        String path = getPath(tenantId, uri);
        if (!exists(tenantId, namespace, uri)) {
            path = path + "/";
        }
        return getAttributes(uri, path);
    }

    @Override
    public FileAttributes getInstanceAttributes(@Nullable String namespace, URI uri) throws IOException {
        String path = getPath(uri);
        if (!exists(this.blob(uri))) {
            path = path + "/";
        }
        return getAttributes(uri, path);
    }

    private FileAttributes getAttributes(URI uri, String path) throws FileNotFoundException {
        Blob blob = this.storage.get(this.blob(path));
        if (blob == null) {
            throw new FileNotFoundException("%s not found.".formatted(uri));
        }
        return getGcsFileAttributes(blob);
    }

    private FileAttributes getGcsFileAttributes(Blob blob) {
        GcsFileAttributes.GcsFileAttributesBuilder builder = GcsFileAttributes.builder()
            .fileName(new File(blob.getName()).getName())
            .blobInfo(blob.asBlobInfo());
        if (blob.getName().endsWith("/")) {
            builder.isDirectory(true);
        }
        return builder.build();
    }

    @Override
    public URI put(String tenantId, @Nullable String namespace, URI uri, StorageObject storageObject) throws IOException {
        String path = getPath(tenantId, uri);
        BlobInfo blobInfo = BlobInfo
            .newBuilder(this.blob(tenantId, uri))
            .setMetadata(storageObject.metadata())
            .build();
        return put(uri, storageObject, path, blobInfo);
    }

    @Override
    public URI putInstanceResource(@Nullable String namespace, URI uri, StorageObject storageObject) throws IOException {
        String path = getPath(uri);
        BlobInfo blobInfo = BlobInfo
            .newBuilder(this.blob(uri))
            .setMetadata(storageObject.metadata())
            .build();
        return put(uri, storageObject, path, blobInfo);
    }

    private URI put(URI uri, StorageObject storageObject, String path, BlobInfo blobInfo)
        throws IOException {
        try {
            mkdirs(path);
            try (
                WriteChannel writer = this.storage.writer(blobInfo);
                InputStream data = storageObject.inputStream()
            ) {
                byte[] buffer = new byte[10_240];

                int limit;
                while ((limit = data.read(buffer)) >= 0) {
                    writer.write(ByteBuffer.wrap(buffer, 0, limit));
                }
            }

            return createUri(uri.getPath());
        } catch (StorageException e) {
            throw new IOException(e);
        }
    }

    @Override
    public Optional<PresignedRequest> presign(PresignRequest request) throws IOException {
        var method = request.method();
        var path = getPath(request.tenantId(), request.uri());
        var headers = new HashMap<String, String>();
        var options = new ArrayList<Storage.SignUrlOption>(
            List.of(
                Storage.SignUrlOption.withV4Signature(),
                Storage.SignUrlOption.httpMethod(HttpMethod.valueOf(method.name()))
            )
        );
        if (PresignedRequest.Method.PUT == method) {
            mkdirs(path);
            request.metadata().forEach((key, value) -> headers.put(METADATA_HEADER_PREFIX + key, value));
            options.add(Storage.SignUrlOption.withExtHeaders(headers));
        }

        GcsClientFactory.federatedSigner(this.storage.getOptions()).ifPresent(signer -> options.add(Storage.SignUrlOption.signWith(signer)));

        var ttlSeconds = Math.min(request.ttl().toSeconds(), MAX_SIGNED_URL_TTL.toSeconds());
        try {
            var url = this.storage.signUrl(BlobInfo.newBuilder(blob(path)).build(), ttlSeconds, TimeUnit.SECONDS, options.toArray(Storage.SignUrlOption[]::new));
            return Optional.of(PresignedRequest.builder().method(method).url(url.toURI()).headers(headers).build());
        } catch (IllegalStateException e) {
            throw new IllegalStateException(CANNOT_SIGN_MESSAGE.formatted(bucket), e);
        } catch (ServiceAccountSigner.SigningException e) {
            throw new IOException(CANNOT_SIGN_MESSAGE.formatted(bucket), e);
        } catch (StorageException | URISyntaxException e) {
            throw new IOException(e);
        }
    }

    private void mkdirs(String path) {
        if (path == null || path.isEmpty())
            return;

        String dirPath = path.endsWith("/") ? path : path.substring(0, path.lastIndexOf('/') + 1);

        String[] parts = dirPath.split("/");
        StringBuilder currentPath = new StringBuilder();

        for (String part : parts) {
            if (!part.isEmpty()) {
                currentPath.append(part).append("/");
                String dir = currentPath.toString();

                if (!exists(blob(dir))) {
                    try {
                        BlobInfo blobInfo = BlobInfo.newBuilder(blob(dir)).build();
                        storage.create(blobInfo);
                    } catch (StorageException e) {
                        log.warn("Failed to create directory: {}", dir, e);
                    }
                }
            }
        }
    }

    @Override
    public boolean delete(String tenantId, @Nullable String namespace, URI uri) throws IOException {
        FileAttributes fileAttributes;
        try {
            fileAttributes = getAttributes(tenantId, namespace, uri);
        } catch (FileNotFoundException e) {
            return false;
        }

        if (fileAttributes.getType() == FileAttributes.FileType.Directory) {
            return !this.deleteByPrefix(
                tenantId,
                namespace,
                uri.getPath().endsWith("/") ? uri : pathUri(uri.getPath() + "/")
            ).isEmpty();
        }

        return this.storage.delete(this.blob(tenantId, uri));
    }

    @Override
    public boolean deleteInstanceResource(@Nullable String namespace, URI uri) throws IOException {
        FileAttributes fileAttributes;
        try {
            fileAttributes = getInstanceAttributes(namespace, uri);
        } catch (FileNotFoundException e) {
            return false;
        }

        if (fileAttributes.getType() == FileAttributes.FileType.Directory) {
            return !this.deleteByPrefix(
                uri.getPath().endsWith("/") ? uri : pathUri(uri.getPath() + "/")
            ).isEmpty();
        }

        return this.storage.delete(this.blob(uri));
    }

    @Override
    public URI createDirectory(String tenantId, @Nullable String namespace, URI uri) {
        String path = getPath(tenantId, uri);
        return createDirectory(uri, path);
    }

    @Override
    public URI createInstanceDirectory(String namespace, URI uri) {
        return createDirectory(uri, getPath(uri));
    }

    private URI createDirectory(URI uri, String path) {
        if (!path.endsWith("/")) {
            path = path + "/";
        }
        mkdirs(path);
        return createUri(uri.getPath());
    }

    @Override
    public URI move(String tenantId, @Nullable String namespace, URI from, URI to) throws IOException {
        String path = getPath(tenantId, from);
        Map<URI, BlobId> toDelete = new LinkedHashMap<>();

        if (getAttributes(tenantId, namespace, from).getType() == FileAttributes.FileType.File) {
            // move just a file
            BlobId source = blob(path);
            BlobId target = blob(tenantId, to);
            copyForMove(source, target, toDelete);
        } else {
            // move directories
            String prefix = (!path.endsWith("/")) ? path + "/" : path;

            Page<Blob> list = this.storage.list(bucket, Storage.BlobListOption.prefix(prefix));
            list.streamAll().forEach(blob ->
            {
                BlobId target = blob(getPath(tenantId, to) + "/" + blob.getName().substring(prefix.length()));
                copyForMove(blob.getBlobId(), target, toDelete);
            });
        }
        batchDeleteWithRetry(toDelete);
        return createUri(to.getPath());
    }

    private void copyForMove(BlobId source, BlobId target, Map<URI, BlobId> toDelete) {
        this.storage.copy(Storage.CopyRequest.newBuilder().setSource(source).setTarget(target).build());
        toDelete.put(createUri(source.getName()), source);
    }

    @Override
    public List<URI> purgeByLastModified(
        String tenantId,
        @Nullable String namespace,
        URI prefix,
        @Nullable Instant startDate,
        @Nullable Instant endDate,
        boolean dryRun
    ) throws IOException {
        try {
            var path = getPath(tenantId, prefix);
            Page<Blob> page = storage.list(bucket, Storage.BlobListOption.prefix(path));

            var matched = new ArrayList<URI>();
            var chunk = new ArrayList<BlobId>(BATCH_DELETE_LIMIT);

            for (var blob : page.iterateAll()) {
                if (blob.getName().endsWith("/")) {
                    continue;
                }
                var updateTime = blob.getUpdateTimeOffsetDateTime();
                if (isInWindow(updateTime, startDate, endDate)) {
                    matched.add(createUri(prefix.getPath() + blob.getName().substring(path.length())));
                    if (!dryRun) {
                        chunk.add(blob.getBlobId());
                        if (chunk.size() == BATCH_DELETE_LIMIT) {
                            batchDelete(chunk);
                            chunk.clear();
                        }
                    }
                }
            }

            if (!chunk.isEmpty()) {
                batchDelete(chunk);
            }

            return matched;
        } catch (StorageException e) {
            throw new IOException(e);
        }
    }

    private static boolean isInWindow(OffsetDateTime updateTime, Instant startDate, Instant endDate) {
        if (updateTime == null) {
            return false;
        }
        var instant = updateTime.toInstant();
        if (startDate != null && instant.isBefore(startDate)) {
            return false;
        }
        if (endDate != null && instant.isAfter(endDate)) {
            return false;
        }
        return true;
    }

    private void batchDelete(List<BlobId> blobIds) throws IOException {
        var toDelete = new LinkedHashMap<URI, BlobId>();
        for (var blobId : blobIds) {
            toDelete.put(createUri(blobId.getName()), blobId);
        }
        bulkDelete(toDelete);
    }

    @Override
    public List<URI> deleteByPrefix(String tenantId, @Nullable String namespace, URI storagePrefix) throws IOException {
        try {
            Map<URI, BlobId> toDelete = new LinkedHashMap<>();

            String prefix = getPath(tenantId, storagePrefix);

            Page<Blob> blobs = this.storage
                .list(bucket, Storage.BlobListOption.prefix(prefix));

            for (Blob blob : blobs.iterateAll()) {
                BlobId blobId = blob.getBlobId();
                toDelete.put(createUri(blobId.getName().replaceFirst(tenantId, "").replaceAll("/$", "")), blobId);
            }

            return bulkDelete(toDelete);
        } catch (StorageException e) {
            throw new IOException(e);
        }
    }

    private List<URI> deleteByPrefix(URI storagePrefix) throws IOException {
        try {
            Map<URI, BlobId> toDelete = new LinkedHashMap<>();

            String prefix = getPath(storagePrefix);

            Page<Blob> blobs = this.storage.list(bucket, Storage.BlobListOption.prefix(prefix));

            for (Blob blob : blobs.iterateAll()) {
                BlobId blobId = blob.getBlobId();
                toDelete.put(createUri(blobId.getName().replaceAll("/$", "")), blobId);
            }

            return bulkDelete(toDelete);
        } catch (StorageException e) {
            throw new IOException(e);
        }
    }

    private List<URI> bulkDelete(Map<URI, BlobId> toDelete) throws IOException {
        if (toDelete.isEmpty()) {
            return List.of();
        }

        Map<URI, Boolean> results = batchDeleteWithRetry(toDelete);

        List<URI> failed = results.entrySet().stream()
            .filter(e -> !Boolean.TRUE.equals(e.getValue()))
            .map(Map.Entry::getKey)
            .toList();

        if (!failed.isEmpty()) {
            throw new IOException(
                "Unable to delete all files, failed on [" +
                    failed.stream().map(URI::getPath).collect(Collectors.joining(", ")) +
                    "]"
            );
        }

        return new ArrayList<>(toDelete.keySet());
    }

    /**
     * Submits the given deletes as GCS batches, re-submitting only the objects that failed transiently.
     * The SDK runs batches of 100 operations sequentially, so when a submit fails midway the results of the
     * sub-batches that already completed are kept and only the remaining objects are retried. A retryable
     * per-object error inside a successful batch response retries just that object. A {@link StorageBatch}
     * is single-use, so a fresh batch is built on every attempt.
     *
     * @return per-URI deletion outcome ({@code true} when the object was deleted)
     * @throws IOException when some objects could not be deleted after all attempts, or on a non-retryable error
     */
    private Map<URI, Boolean> batchDeleteWithRetry(Map<URI, BlobId> toDelete) throws IOException {
        var outcome = new LinkedHashMap<URI, Boolean>();
        var pending = new LinkedHashMap<>(toDelete);
        var maybeDeleted = new HashSet<URI>();
        var fatal = new LinkedHashMap<URI, StorageException>();
        StorageException last = null;
        var attempts = 0;
        // consecutive rounds without progress; reset whenever a round settles at least one object, so a huge
        // delete made of many sub-batches is not failed by scattered transient errors that each make progress
        var stalled = 0;

        while (!pending.isEmpty() && stalled < BATCH_SUBMIT_MAX_ATTEMPTS) {
            attempts++;
            var batch = this.storage.batch();
            var results = new LinkedHashMap<URI, StorageBatchResult<Boolean>>();
            pending.forEach((uri, blobId) -> results.put(uri, batch.delete(blobId)));

            StorageException submitError = null;
            try {
                batch.submit();
            } catch (StorageException e) {
                submitError = e;
                last = e;
            }
            var submitRetryable = submitError != null && submitError.isRetryable();

            var next = new LinkedHashMap<URI, BlobId>();
            var roundError = submitError;
            for (var entry : results.entrySet()) {
                var uri = entry.getKey();
                var result = entry.getValue();
                if (!result.completed()) {
                    if (submitError == null) {
                        // 2xx batch response without this object's part: its outcome is unknown, so retry it
                        roundError = new StorageException(0, "GCS batch response is missing the result for this object");
                        last = roundError;
                    } else if (!submitRetryable) {
                        fatal.put(uri, submitError);
                        continue;
                    }
                    // otherwise the submit failed and this object's sub-batch never ran
                    maybeDeleted.add(uri);
                    next.put(uri, pending.get(uri));
                    continue;
                }
                try {
                    // a 404 after a transient failure means an earlier attempt did delete the object
                    outcome.put(uri, Boolean.TRUE.equals(result.get()) || maybeDeleted.contains(uri));
                } catch (StorageException e) {
                    last = e;
                    if (e.isRetryable()) {
                        roundError = e;
                        maybeDeleted.add(uri);
                        next.put(uri, pending.get(uri));
                    } else {
                        fatal.put(uri, e);
                    }
                }
            }
            var progressed = next.size() < pending.size();
            pending = next;
            // a non-retryable submit failure (e.g. 401/403) will not heal by retrying
            if (submitError != null && !submitRetryable) {
                break;
            }
            // a round that settled something counts as the first attempt of a new series
            stalled = progressed ? 1 : stalled + 1;
            if (!next.isEmpty()) {
                retryRound(stalled, next.size(), roundError);
            }
        }

        if (pending.isEmpty() && fatal.isEmpty()) {
            return outcome;
        }

        var failed = new ArrayList<URI>(fatal.keySet());
        failed.addAll(pending.keySet());
        var shown = failed.stream().limit(MAX_FAILED_URIS_IN_MESSAGE).map(URI::getPath).collect(Collectors.joining(", "));
        var more = failed.size() > MAX_FAILED_URIS_IN_MESSAGE ? " and %d more".formatted(failed.size() - MAX_FAILED_URIS_IN_MESSAGE) : "";
        // prefer the first non-retryable error (e.g. a 403) over a later transient one, so it is not masked
        var cause = fatal.isEmpty() ? last : fatal.firstEntry().getValue();
        throw new IOException(
            "Unable to delete %d object(s) from bucket '%s' after %d attempt(s): [%s%s]. Check whether the GCS error is transient or the credentials lack the 'storage.objects.delete' permission."
                .formatted(failed.size(), bucket, attempts, shown, more),
            cause
        );
    }

    private void retryRound(int attempt, int count, StorageException cause) {
        if (attempt >= BATCH_SUBMIT_MAX_ATTEMPTS) {
            return;
        }
        log.warn("GCS batch delete: {} object(s) failed (code {}) on attempt {}/{}, retrying: {}",
            count, cause.getCode(), attempt, BATCH_SUBMIT_MAX_ATTEMPTS, cause.getMessage());
        sleepBackoff(attempt);
    }

    private static void sleepBackoff(int attempt) {
        var delay = RETRY_BACKOFF_BASE_MS << (attempt - 1);
        var jittered = delay / 2 + ThreadLocalRandom.current().nextLong(delay / 2 + 1);
        try {
            Thread.sleep(jittered);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new StorageException(0, "Interrupted while retrying GCS batch delete", e);
        }
    }

    private static URI createUri(String key) {
        try {
            return new URI("kestra", "", key.startsWith("/") ? key : "/" + key, null, null);
        } catch (URISyntaxException e) {
            throw new IllegalArgumentException("Invalid Kestra storage path: " + key, e);
        }
    }

    private static URI pathUri(String path) {
        try {
            return new URI(null, null, path, null);
        } catch (URISyntaxException e) {
            throw new IllegalArgumentException("Invalid storage path: " + path, e);
        }
    }
}
