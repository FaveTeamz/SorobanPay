# Backend service role operations

Set `SERVICE_ROLE` to `api`, `indexer`, or `worker` at startup. Each role has a
bounded PostgreSQL pool default (10, 5, and 5 connections respectively). Override
with `DB_POOL_MAX_API`, `DB_POOL_MAX_INDEXER`, or `DB_POOL_MAX_WORKER`; the value
must be a positive integer no greater than 10. Set `DB_REPLICAS_<ROLE>` and
`DB_CONNECTION_BUDGET` to validate the aggregate configured allocation.

Pool metrics expose only total, idle, and waiting counts. Trace propagation
across queued webhook jobs accepts only a W3C `traceparent` value; authorization
headers and other request headers are not copied into job state.

Startup configuration validation reports environment variable names and safe
shape constraints. Secret values such as database passwords and signing keys
are never included in validation errors.
