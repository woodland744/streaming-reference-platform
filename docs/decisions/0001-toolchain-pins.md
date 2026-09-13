# 0001 Toolchain pins

Date: 2026-10-12. Status: accepted (team lead autonomous decision KTD1, resolved in M0/U1).

Every image is pinned by the digest `docker pull` returned on 2026-10-12. The tag stays in
the reference for readability; Docker resolves the digest. To bump a pin, pull the new tag,
read `docker image inspect --format '{{index .RepoDigests 0}}'`, update `compose.yaml` or
`Dockerfile` and this table, and rerun `make check-compose`.

## Images

| Use | Reference | Digest | Default user |
|---|---|---|---|
| Kafka (KRaft) | `apache/kafka:4.3.1` | `sha256:77e3df9054047a88b520d0cc46e16696d3b22022e1d580aeccd2632df6532837` | appuser (1000) |
| Flink base of `flink-job` | `flink:2.2.1-java17` | `sha256:140c3909f06cbea741be78fc630e809fae9dadcbfa492a684acf39efbbf68946` | flink (9999) |
| PostgreSQL | `postgres:18.6-trixie` | `sha256:74935e72241653ca55e0414067e6d8763aceb8a810eb51b452253ec3dcfc4336` | root, runs as postgres (999) |
| Python base of `python-runtime` and `dev` | `python:3.12-slim-trixie` (Python 3.12.15) | `sha256:a6e34c598f2467ed0e9a8d349809fcd8b5c603269512df273a0bb1784edc11b1` | root |
| Temurin 17 and Maven copied into `dev` | `maven:3.9-eclipse-temurin-17` (Maven 3.9.16, Temurin 17.0.20.1) | `sha256:1a352420f7aba21f5ad08df31bab55f74c013fb491f1ae8ab1dd7ff9ed698584` | root |
| Prometheus | `prom/prometheus:v3.15.0` | `sha256:efd719c99d83b060d9daefdcf00360461adf279f45ef5391f8d111892118753e` | nobody (65534) |
| Grafana | `grafana/grafana:13.2.3` | `sha256:b28bae15e219c998fb0e0424ed724930cc61b1f61fb404d47c862f9a23f9e572` | 472 |

`postgres:18.6` is pinned through its `-trixie` variant so the tag names the Debian release.

## Packages

- Python: direct pins in `requirements.in` (KTD1: dbt-core 1.12.5, dbt-postgres 1.11.0,
  Streamlit 1.65.0, confluent-kafka 2.16.0, psycopg 3.3.6, rfc8785 0.1.4, prometheus_client
  0.26.0, plus pytest 9.1.1); `requirements.lock` holds every transitive pin with hashes,
  compiled by uv 0.13.0 for CPython 3.12 on x86_64 Linux and installed with `--require-hashes`.
- Debian (trixie): `locales=2.41-12+deb13u4` (same version as the base image's libc6) and
  `postgresql-client-17=17.11-0+deb13u1`. The client is one major behind the 18.6 server,
  which psql supports for ordinary use. Debian mirrors keep only the current point release, so
  a rebuild after a security update can fail on these pins; bump them, never unpin.
- Java: Flink 2.2.1, `flink-connector-kafka` 5.0.0-2.2 and the PostgreSQL JDBC driver
  42.7.14 are fixed versions in `flink/pom.xml`; Maven plugins are pinned there too.

## Availability check

Every KTD1 version existed on 2026-10-12, so nothing was bumped.
