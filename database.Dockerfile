FROM postgres:17

# Copy pre-built PostgreSQL 17 extension layers from pglayers
COPY --from=ghcr.io/pglayers/pgx-postgis:17 / /
COPY --from=ghcr.io/pglayers/pgx-h3_pg:17 / /
COPY --from=ghcr.io/pglayers/pgx-timescaledb:17 / /

# Preload TimescaleDB for newly initialized clusters
RUN echo "shared_preload_libraries = 'timescaledb'" >> /usr/share/postgresql/17/postgresql.conf.sample
