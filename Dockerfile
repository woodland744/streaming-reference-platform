# Toolchain images (KTD1). Every base is pinned by digest; docs/decisions/0001-toolchain-pins.md
# records the tag each digest was resolved from and when.
#
# Targets:
#   python-runtime  producer, loader, warehouse runner, dashboard, probe
#   dev             python-runtime plus Temurin 17, Maven and psql (tests, dbt, Maven builds)
#   oracle          the bare Python base: authoring helpers and the reference replay (KTD57)
#   flink-job       JobManager, TaskManager and flink-client, with the job's runtime dependencies in lib/
#                   (run `make job-jar` first; the job jar itself is mounted from flink/target)

FROM maven:3.9-eclipse-temurin-17@sha256:1a352420f7aba21f5ad08df31bab55f74c013fb491f1ae8ab1dd7ff9ed698584 AS maven

FROM python:3.12-slim-trixie@sha256:a6e34c598f2467ed0e9a8d349809fcd8b5c603269512df273a0bb1784edc11b1 AS python-runtime
ARG UID=1000
ARG GID=1000
ENV TZ=UTC \
    LANG=C.UTF-8 \
    PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1
# en_US and tr_TR are installed so the locale-independence checks run under a real locale (KTD14).
RUN apt-get update \
 && apt-get install -y --no-install-recommends locales=2.41-12+deb13u4 \
 && printf 'en_US.UTF-8 UTF-8\ntr_TR.UTF-8 UTF-8\n' > /etc/locale.gen \
 && locale-gen \
 && rm -rf /var/lib/apt/lists/*
COPY requirements.lock /tmp/requirements.lock
RUN pip install --no-cache-dir --require-hashes -r /tmp/requirements.lock && rm /tmp/requirements.lock
RUN groupadd -g "${GID}" app && useradd -u "${UID}" -g "${GID}" -m -d /home/app app
WORKDIR /workspace
USER ${UID}:${GID}

# The oracle (KTD57): the same pinned Python base with no third-party package installed, so
# nothing of the implementation's dependencies is importable or even present.
FROM python:3.12-slim-trixie@sha256:a6e34c598f2467ed0e9a8d349809fcd8b5c603269512df273a0bb1784edc11b1 AS oracle
ARG UID=1000
ARG GID=1000
ENV TZ=UTC \
    LANG=C.UTF-8 \
    PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1
RUN groupadd -g "${GID}" app && useradd -u "${UID}" -g "${GID}" -m -d /home/app app \
 && mkdir /oracle
# The image's own files by content: oracle/check.py allows a file outside /oracle only if its
# path and SHA-256 are in this manifest, so nothing mounted or added later passes unnoticed.
RUN find / -xdev \( -path /proc -o -path /sys -o -path /dev \) -prune -o -type f -print0 \
      | xargs -0 sha256sum > /opt/oracle-image.sha256.tmp \
 && mv /opt/oracle-image.sha256.tmp /opt/oracle-image.sha256
WORKDIR /oracle
USER ${UID}:${GID}

FROM python-runtime AS dev
USER root
COPY --from=maven /opt/java/openjdk /opt/java/openjdk
COPY --from=maven /usr/share/maven /usr/share/maven
ENV JAVA_HOME=/opt/java/openjdk \
    MAVEN_HOME=/usr/share/maven \
    MAVEN_OPTS=-Xmx512m \
    PATH=/opt/java/openjdk/bin:/usr/share/maven/bin:${PATH}
RUN apt-get update \
 && apt-get install -y --no-install-recommends postgresql-client-17=17.11-0+deb13u1 \
 && rm -rf /var/lib/apt/lists/* \
 && mkdir -p /home/app/.m2 \
 && chown "${UID}:${GID}" /home/app/.m2
# The data contracts toolkit (v0.1.1, KTD77): the vendored wheel, pinned by its SHA-256 in
# requirements-contracts.lock (the lock's ./vendor path resolves from /tmp). Only dev gets it.
COPY requirements-contracts.lock /tmp/requirements-contracts.lock
COPY vendor/ /tmp/vendor/
RUN cd /tmp && pip install --no-cache-dir --require-hashes -r /tmp/requirements-contracts.lock \
 && rm -rf /tmp/requirements-contracts.lock /tmp/vendor
USER ${UID}:${GID}

FROM flink:2.2.1-java17@sha256:140c3909f06cbea741be78fc630e809fae9dadcbfa492a684acf39efbbf68946 AS flink-job
USER root
# The checkpoint volume inherits this directory's owner on first mount (KTD2).
RUN mkdir -p /opt/flink/checkpoints && chown flink:flink /opt/flink/checkpoints
COPY --chown=flink:flink flink/conf/config.yaml /opt/flink/conf/config.yaml
# The job's runtime dependencies (built by `make job-jar` into flink/target/lib) load from lib/
# in the system class loader, so job class loaders can be collected after cancel (KTD42).
COPY flink/target/lib/ /opt/flink/lib/
USER flink
