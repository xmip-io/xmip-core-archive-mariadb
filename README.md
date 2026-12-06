# xmip-core-archive-mariadb

MariaDB archive target: one item is one row of an archive table. A technology of [xmip-core-archive](https://github.com/xmip-io/xmip-core-archive).

The store is the capability's `archive::sql::SqlArchive`; this crate is its
`archive::sql::Database`, `MariaDb` — the SQL the server speaks (`MariaDB`'s, `sql::MARIADB`,
from `xmip-core-library-sql`) and the connection through
[xmip-core-library-mariadb](https://github.com/xmip-io/xmip-core-library-mariadb),
the protocol the MariaDB transport speaks too.
An archive here is `SqlArchive::<MariaDb>::new(server, database, user)`.

It logs in with no secret, the empty answer an account without a password
takes: a password is said by a login mechanism's own module (ADR-0068,
amendment 2026-12-04), the archive is handed none, and one given with
`SqlArchive::with_password` is refused in words, never sent (open problem
286).

## Verification

The included workflow is manual-only and calls the versioned shared workflow at
`xmip-io/.github@v1`.
