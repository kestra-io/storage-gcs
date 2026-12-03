package io.kestra.storage.gcs;

import java.util.HashSet;
import java.util.Set;

import org.apache.http.HttpException;
import org.apache.http.HttpHost;
import org.apache.http.HttpRequest;
import org.apache.http.impl.conn.DefaultProxyRoutePlanner;
import org.apache.http.protocol.HttpContext;

/**
 * Sends everything through the proxy except the GCE metadata server, which is only reachable directly: proxying it would
 * hang the Application Default Credentials lookup and the token calls on GCE/GKE.
 */
class MetadataBypassRoutePlanner extends DefaultProxyRoutePlanner {
    private static final String METADATA_HOST_ENV = "GCE_METADATA_HOST";

    private final Set<String> directHosts = new HashSet<>(Set.of("169.254.169.254", "metadata.google.internal", "metadata"));

    MetadataBypassRoutePlanner(HttpHost proxy) {
        this(proxy, System.getenv(METADATA_HOST_ENV));
    }

    MetadataBypassRoutePlanner(HttpHost proxy, String metadataHost) {
        super(proxy);
        if (metadataHost != null && !metadataHost.isBlank()) {
            directHosts.add(hostPart(metadataHost.trim()).toLowerCase());
        }
    }

    @Override
    protected HttpHost determineProxy(HttpHost target, HttpRequest request, HttpContext context) throws HttpException {
        return directHosts.contains(target.getHostName().toLowerCase()) ? null : super.determineProxy(target, request, context);
    }

    private static String hostPart(String value) {
        var withoutScheme = value.contains("://") ? value.substring(value.indexOf("://") + 3) : value;
        if (withoutScheme.startsWith("[")) {
            var end = withoutScheme.indexOf(']');
            return end > 0 ? withoutScheme.substring(1, end) : withoutScheme;
        }
        var colon = withoutScheme.indexOf(':');
        return colon >= 0 ? withoutScheme.substring(0, colon) : withoutScheme;
    }
}
