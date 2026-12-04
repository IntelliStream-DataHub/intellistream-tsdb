#!/bin/sh
# SPDX-License-Identifier: AGPL-3.0-only
# Configures Maven for GitHub Actions runners so transient HTTP 429 rate limits on repo.maven.apache.org do not
# fail the clients and integration jobs:
#   - Adds Google Cloud's Maven Central mirror as a repository ahead of central (falls back to central if a newly
#     released artifact is not mirrored yet, unlike <mirrorOf>central</mirrorOf>).
#   - Raises Maven Resolver's HTTP retry count/backoff (both Resolver 1.9.x `aether.connector.http.*` used by
#     Maven 3.9.x and Resolver 2.x `aether.transport.http.*` for Maven 4) and lowers parallel download threads via
#     MAVEN_ARGS.
set -eu

if [ "${GITHUB_ACTIONS:-}" != "true" ]; then
    echo "configure-maven.sh: refusing to overwrite \$HOME/.m2/settings.xml outside GitHub Actions" >&2
    exit 2
fi

mvn --version || true

mkdir -p "$HOME/.m2"
cat > "$HOME/.m2/settings.xml" <<'EOF'
<settings xmlns="http://maven.apache.org/SETTINGS/1.0.0"
          xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance"
          xsi:schemaLocation="http://maven.apache.org/SETTINGS/1.0.0 https://maven.apache.org/xsd/settings-1.0.0.xsd">
  <profiles>
    <profile>
      <id>ci-central-mirror</id>
      <repositories>
        <repository>
          <id>google-maven-central</id>
          <name>GCS Maven Central mirror</name>
          <url>https://maven-central.storage-download.googleapis.com/maven2</url>
          <releases><enabled>true</enabled></releases>
          <snapshots><enabled>false</enabled></snapshots>
        </repository>
      </repositories>
      <pluginRepositories>
        <pluginRepository>
          <id>google-maven-central</id>
          <name>GCS Maven Central mirror</name>
          <url>https://maven-central.storage-download.googleapis.com/maven2</url>
          <releases><enabled>true</enabled></releases>
          <snapshots><enabled>false</enabled></snapshots>
        </pluginRepository>
      </pluginRepositories>
    </profile>
  </profiles>
  <activeProfiles>
    <activeProfile>ci-central-mirror</activeProfile>
  </activeProfiles>
</settings>
EOF

retry_args=""
for opt in \
    -Daether.connector.http.retryHandler.count=6 \
    -Daether.connector.http.retryHandler.interval=5000 \
    -Daether.connector.http.retryHandler.intervalMax=30000 \
    -Daether.connector.http.retryHandler.serviceUnavailable=429,502,503,504 \
    -Daether.transport.http.retryHandler.count=6 \
    -Daether.transport.http.retryHandler.interval=5000 \
    -Daether.transport.http.retryHandler.intervalMax=30000 \
    -Daether.transport.http.retryHandler.serviceUnavailable=429,502,503,504 \
    -Daether.connector.basic.threads=2; do
    retry_args="${retry_args:+$retry_args }$opt"
done
if [ -n "${GITHUB_ENV:-}" ]; then
    printf 'MAVEN_ARGS=%s\n' "${MAVEN_ARGS:+$MAVEN_ARGS }$retry_args" >> "$GITHUB_ENV"
fi
