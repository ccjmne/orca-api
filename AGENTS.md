# Local Development Notes

## Communication

- KISS: explain things simply and briefly. Lead with the result or next action.
- Prefer an ELI5/TL;DR answer. Add detail only when asked or when needed for
  safety.
- Do not narrate routine steps or repeat information.

## Safety

- Treat database dumps as sensitive local files. Do not commit them.
- Do not use `orca.conf` or `rsp-server-config.json` to launch a local server.
  They may contain stale production connection details or cloud credentials.
- Keep demo mode disabled when using a restored database. Enabling `-Ddemo=true`
  causes the application to replace database contents and may perform S3
  operations.
- Confirm port `5432` is free before starting the local PostgreSQL container.
- Use one Maven build thread (`-T 1`) to avoid consuming excessive resources.

## Local Services

The established local environment uses:

| Service | Container | Host address | Docker network |
| --- | --- | --- | --- |
| PostgreSQL 16 | `orca-db-test` | `0.0.0.0:5432` | `orca-test-network` |
| Tomcat 9 / API | `orca-api-test` | `0.0.0.0:8080` | `orca-test-network` |

Local database connection:

```text
Database: orca_test
Username: postgres
Password: postgres
```

These are local test credentials only.

## Routine Start And Stop

Build the WAR and repository-owned Tomcat image:

```bash
mvn -T 1 package
docker compose build
```

Start the existing database, then run the API against restored `orca_test` data:

```bash
docker compose -f compose.db.yaml up -d
docker compose up -d
```

If the database container was created outside Compose, start it with
`docker start orca-db-test` instead.

Stop the API without stopping PostgreSQL:

```bash
docker compose down
```

Follow server logs:

```bash
docker compose logs --follow api
```

Connect to PostgreSQL from the host:

```bash
PGPASSWORD=postgres psql \
  --host 127.0.0.1 \
  --port 5432 \
  --username postgres \
  --dbname orca_test
```

The API base URL is:

```text
http://127.0.0.1:8080/api/
```

Safe smoke checks:

```bash
curl --silent --show-error --output /dev/null \
  --write-out 'client endpoint: HTTP %{http_code}\n' \
  http://127.0.0.1:8080/api/client/

curl --silent --show-error --output /dev/null \
  --write-out 'auth endpoint: HTTP %{http_code}\n' \
  --request POST http://127.0.0.1:8080/api/auth/
```

Expected statuses are `200` for the client endpoint and `401` for an
unauthenticated authentication request.

## Isolated Demo Mode

Never enable demo mode against `orca_test`: startup truncates and replaces all
database contents. Use a separate disposable `orca_demo` database. Local demo
resets skip S3 cleanup by default; set `-Ddemo-s3-cleanup=true` only when cloud
cleanup is explicitly intended and correctly configured.

Initialize a fresh disposable demo database from the restored database's schema,
including PostgreSQL's required search extensions:

```bash
./docker/init-demo-db.sh
```

Then run the API in demo mode:

```bash
docker compose --profile demo up --detach --build api-demo
```

Stop it with:

```bash
docker compose stop api-demo
```

The built-in demo administrator credentials are:

```text
Username: root
Password: pwd
```

The WAR configures permissive CORS responses itself. Tomcat deployment does
not need a separate global CORS filter.

## One-Time Database Setup

Put the local dump `dump-peidf-202609211410.sql` in the repository root, then
start PostgreSQL and restore the dump into an empty database:

```bash
docker compose -f compose.db.yaml run --rm restore
```

For a database container created outside Compose, start it first and use
`restore-existing` in place of `restore`. Both commands refuse to overwrite a
database that already contains tables and create the required extensions.

Basic post-restore checks:

```bash
PGPASSWORD=postgres psql \
  --host 127.0.0.1 \
  --port 5432 \
  --username postgres \
  --dbname orca_test \
  --no-psqlrc \
  --command="
    SELECT count(*) AS public_tables
    FROM information_schema.tables
    WHERE table_schema = 'public' AND table_type = 'BASE TABLE';

    SELECT count(*) AS type_definitions FROM trainingtypes_defs;
    SELECT count(*) AS unmapped_certificate_links
    FROM trainingtypes_certificates
    WHERE ttce_ttdf_fk IS NULL;

    SELECT extname
    FROM pg_extension
    WHERE extname IN ('unaccent', 'pg_trgm')
    ORDER BY extname;
  "
```

## jOOQ Code Generation

`orca-api` depends on:

```text
org.ccjmne.orca:orca-jooq-codegen:2.7.0
```

That artifact may not be available from the configured Maven repositories. Its
sibling source repository is expected at:

```text
../orca-jooq-codegen
```

With the local PostgreSQL container running on port `5432`, install the
generated artifact locally from `../orca-jooq-codegen`:

```bash
mvn -T 1 -Ddb_name=orca_test install
```

The generated artifact must match the schema being used by the API.

## Build The API

After installing the codegen artifact:

```bash
mvn -T 1 package
```

The output is:

```text
target/api.war
```

## One-Time API Setup

The database Compose file sets up `orca-test-network`. For a database container
created outside Compose, create the network and attach PostgreSQL if needed:

```bash
docker network create orca-test-network
docker network connect orca-test-network orca-db-test
```

PostgreSQL uses port `5432` on both the Docker network and the host.

## Redeploy After A Build

Rebuild the WAR and recreate whichever API service is active:

```bash
mvn -T 1 package
docker compose --profile demo up --detach --build --force-recreate api-demo
```

## Cleanup

Remove the API container:

```bash
docker rm --force orca-api-test
```

Remove the database container while retaining its data:

```bash
docker rm --force orca-db-test
```

Permanently remove the restored local database:

```bash
docker volume rm orca-db-test-data
```

Remove the private network after its containers have been removed:

```bash
docker network rm orca-test-network
```
