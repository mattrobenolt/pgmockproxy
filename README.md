# pgmockproxy

A small PostgreSQL wire-protocol proxy that logs frontend and backend messages as JSON while forwarding traffic to a real PostgreSQL server.

## Usage

```sh
go run go.withmatt.com/pgmockproxy@latest -listen 127.0.0.1:15432 -remote 127.0.0.1:5432
```

For local development:

```sh
go run . -listen 127.0.0.1:15432 -remote 127.0.0.1:5432
```

`-remote` may be a TCP address or a Unix socket path.
