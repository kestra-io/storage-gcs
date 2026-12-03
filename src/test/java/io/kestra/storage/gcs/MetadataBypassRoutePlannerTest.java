package io.kestra.storage.gcs;

import org.apache.http.HttpHost;
import org.apache.http.message.BasicHttpRequest;
import org.apache.http.protocol.BasicHttpContext;
import org.junit.jupiter.api.Test;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.notNullValue;
import static org.hamcrest.Matchers.nullValue;

class MetadataBypassRoutePlannerTest {
    private static final HttpHost PROXY = new HttpHost("proxy.example.com", 3128);

    private static HttpHost route(MetadataBypassRoutePlanner planner, String host) throws Exception {
        var route = planner.determineRoute(new HttpHost(host, 80), new BasicHttpRequest("GET", "/"), new BasicHttpContext());
        return route.getProxyHost();
    }

    @Test
    void metadataHostsAreDirect() throws Exception {
        var planner = new MetadataBypassRoutePlanner(PROXY, null);

        assertThat(route(planner, "169.254.169.254"), is(nullValue()));
        assertThat(route(planner, "metadata.google.internal"), is(nullValue()));
        assertThat(route(planner, "metadata"), is(nullValue()));
    }

    @Test
    void customMetadataHostIsDirectOnItsHostPart() throws Exception {
        var planner = new MetadataBypassRoutePlanner(PROXY, "my-metadata.internal:8080");

        assertThat(route(planner, "my-metadata.internal"), is(nullValue()));
    }

    @Test
    void googleApisGoThroughTheProxy() throws Exception {
        var planner = new MetadataBypassRoutePlanner(PROXY, null);

        assertThat(route(planner, "storage.googleapis.com"), is(PROXY));
        assertThat(route(planner, "oauth2.googleapis.com"), is(notNullValue()));
    }
}
