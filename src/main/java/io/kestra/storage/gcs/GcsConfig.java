package io.kestra.storage.gcs;

import io.kestra.core.http.client.configurations.ProxyConfiguration;
import io.kestra.core.models.annotations.PluginProperty;

import io.swagger.v3.oas.annotations.media.Schema;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;

public interface GcsConfig {

    @Schema(
        title = "The GCS bucket where to store internal objects."
    )
    @PluginProperty
    @NotNull
    @NotBlank
    String getBucket();

    @Schema(
        title = "Object path prefix within the GCS bucket to store data.",
        description = "If set, all objects will be stored under this prefix (e.g. `bucket/path/`)."
    )
    @PluginProperty
    String getPath();

    @Schema(
        title = "The GCS service account key, as a JSON string.",
        description = "If not provided, the default credentials will be used."
    )
    @PluginProperty(secret = true)
    String getServiceAccount();

    @Schema(
        title = "The GCP project ID."
    )
    @PluginProperty
    String getProjectId();

    @Schema(
        title = "HTTP proxy used for all the calls to GCS and to the Google authentication endpoints.",
        description = """
            The `type` must be `HTTP` for the proxy to be used (it defaults to `DIRECT`, i.e. no proxy; `SOCKS` is rejected), and an empty `address` also means no proxy. The `port` is required, and `username` and `password` must be set together (Basic authentication, the proxy must answer 407 with a `Proxy-Authenticate` challenge).
            The values are read as is from the server configuration, they are not rendered with Pebble, so use environment placeholders for secrets.
            When set, this proxy takes precedence over the JVM proxy flags and the `HTTP(S)_PROXY` environment variables. The GCE metadata server (used by the default credentials on GCE and GKE) is always reached directly.

            ```yaml
            kestra:
              storage:
                type: gcs
                gcs:
                  bucket: my-bucket
                  proxy:
                    type: HTTP
                    address: proxy.example.com
                    port: 3128
                    username: kestra
                    password: ${GCS_PROXY_PASSWORD}
            ```"""
    )
    @PluginProperty(group = "connection")
    ProxyConfiguration getProxy();
}
