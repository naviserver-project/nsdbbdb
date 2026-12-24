# LMDB and Berkeley DB database driver for NaviServer

Release 0.6

This module provides embedded key/value storage for NaviServer, with support
for LMDB (Lightning Memory-Mapped Database) and Berkeley DB. Applications
access either backend through NaviServer's database pools and `ns_db` commands,
using a small command language for storing, retrieving and iterating over
key/value pairs.

For new installations, use LMDB: build with `LMDB=1` to produce `nsdblmdb.so`.
Berkeley DB remains available as an alternative for existing installations;
the default build produces `nsdbbdb.so`. The sections below describe installation
and configuration for both backends.

## Compiling and installing

Build against the LMDB or Berkeley DB library installed on your system.
Use `DBINCLUDE` and `DBLIB` to specify the include and library directories.
The module uses NaviServer's standard `Makefile.module`; set `NAVISERVER`
if NaviServer is installed somewhere other than `/usr/local/ns`.

`make install` also installs this README under `pages/doc/nsdblmdb/README.md`
for the LMDB build, or `pages/doc/nsdbbdb/README.md` for the Berkeley DB build,
relative to the NaviServer installation. Use `make install-module-docs` to
install only the documentation, with the same build options.

### LMDB

Build with LMDB (producing `nsdblmdb.so`):

```sh
make LMDB=1 DBINCLUDE=/opt/local/include DBLIB=/opt/local/lib/
make LMDB=1 DBINCLUDE=/opt/local/include DBLIB=/opt/local/lib/ install
```

### Berkeley DB

The Berkeley DB regression suite has passed on macOS with the MacPorts
`db48` (4.8), `db53` (5.3), and `db62` (6.2) ports. Set `DBINCLUDE` and
`DBLIB` to the directories for the same port. The legacy `db.h` from the
macOS SDK does not provide the API this driver requires.

For example, to build, test, and install `nsdbbdb.so` with `db62`:

```sh
make DBINCLUDE=/opt/local/include/db62 DBLIB=/opt/local/lib/db62 test
make DBINCLUDE=/opt/local/include/db62 DBLIB=/opt/local/lib/db62 install
```

Oracle lists Berkeley DB 18.1 on its
[download page](https://www.oracle.com/database/technologies/related/berkeleydb-downloads.html).
The version jump from 6.2 to 18.1 reflects a numbering change: Oracle switched
to `year.release.build`, making 18.1.x the successor to 6.2.x (also called
12.2.6.2.x). See Oracle's
[18.1 release notes](https://download.oracle.com/otndocs/products/berkeleydb/html/changelog_18_1.html).
The example above does not establish compatibility of this driver with 18.1;
that version should be tested before deployment.

## Sample configuration for LMDB

```tcl
ns_section  ns/db/drivers {
    ns_param lmdb  nsdblmdb.so
}

ns_section  ns/db/driver/lmdb {
    ns_param delimiter   "\n"
    ns_param mapsize     1GB
    ns_param maxreaders  126
    ns_param maxdbs      0
    ns_param reusereadtransactions false
    ns_param debug       false
}

ns_section  ns/db/pools {
    ns_param lmdb "LMDB key/value pool"
}

ns_section  ns/db/pool/lmdb {
    ns_param driver      lmdb
    ns_param datasource  example
    ns_param connections 1
}
```

Starting with release 0.5, the pool's `datasource` selects an LMDB
environment directory. Pools using different directories have separate data.
Pools pointing to the same directory share one open environment and its
unnamed database. A relative `datasource` such as `example` opens
`$homedir/data/lmdb/example`. The driver creates the standard data
directory and the environment directory when needed. Create any
intermediate subdirectories for a nested relative path. An absolute
`datasource` selects the directory directly.

Set `mapsize` in `ns/db/driver/<driver-name>` to provide the default for
each environment. For each omitted driver option, the driver checks the
legacy `ns/db/pool/<driver-name>` section.

### Upgrading an existing LMDB pool

If the pool used a placeholder for `datasource`, set it to the existing
environment directory or use `datasource ""` to keep using `home`. With
an empty `datasource` and no configured `home`, the driver uses
`$homedir/db`. When a nonempty `datasource` and `home` resolve to
different directories, the driver logs both paths and uses `datasource`.
If a previous version resolved a relative `datasource` directly under
`$homedir`, use the absolute path to that directory to keep its data in
place.

If you copied `envflags "nolock"` from the old LMDB example, remove
`nolock` to keep locking enabled. Older versions enabled locking with
that setting because the flag was inverted. The driver now disables
locking when `nolock` is set and logs a startup warning if it reads
the setting from the legacy pool section.

| Parameter | Description |
| --- | --- |
| `datasource` | Pool's LMDB environment directory. |
| `home` | Fallback environment directory for pools with an empty `datasource`. |
| `delimiter` | Key/data delimiter in the `PUT` command; defaults to a newline (`\n`). |
| `mapsize` | Maximum size of the environment's memory map. Defaults to `1GB` of virtual address space. The file grows as data is added. Use `0` for the LMDB library default. |
| `maxreaders` | Maximum reader slots of the environment. An omitted or zero value uses the LMDB default (126). A reader slot is held while a read is running; with `reusereadtransactions`, also while a handle that has read is idle (see below). |
| `reusereadtransactions` | Keep each handle's read-only transaction between reads and renew it for the next read, instead of beginning a new one. Defaults to `false`. See below. |
| `maxdbs` | Maximum named databases. An omitted or zero value uses the LMDB default. |
| `envflags` | Locking is enabled by default. `nolock` disables it and requires the application to provide its own concurrency control. |
| `debug` | Displays debugging messages in the log. |

## Sample configuration for Berkeley DB

```tcl
ns_section  ns/db/drivers {
    ns_param bdb  nsdbbdb.so
}

ns_section  ns/db/pools {
    ns_param bdb "Berkeley DB"
}

ns_section  ns/db/driver/bdb {
    ns_param home        /tmp
    ns_param delimiter   "\n"
    ns_param dbflags     "dup"
    ns_param envflags    "log,txn"
    ns_param pagesize     0
    ns_param cachesize    0
    ns_param hfactor      0
    ns_param btminkey     0
    ns_param dbsync       true
    ns_param debug        false
}

ns_section  ns/db/pool/bdb {
    ns_param driver      bdb
    ns_param datasource  btree:/tmp/bdb.db
}
```

The pool's `datasource` selects its database file. The driver section controls
the shared environment and the driver's defaults. The legacy same-named
pool section supplies settings omitted from the driver section.

| Parameter | Description |
| --- | --- |
| `datasource` | Path to the database file. Prefix with `btree:` or `hash:` to specify the database type, for example `hash:/tmp/db.db`. |
| `home` | Home directory for the database environment. |
| `delimiter` | Key/data delimiter in the `PUT` command; defaults to a newline (`\n`). |
| `dbflags` | `dup` allows duplicates. The driver uses Berkeley DB's normal read isolation by default. `onlycommitted` is accepted for compatibility and has no effect. |
| `envflags` | Comma- or whitespace-delimited environment options. `log` enables logging, `txn` enables transactions and recovery, `private` restricts the environment to one process, and `nolock` disables locking. |
| `pagesize` | Size of the database page. |
| `cachesize` | Size of the memory cache. |
| `hfactor` | Approximate number of keys allowed in a bucket, determining when the hash table grows or shrinks. |
| `btminkey` | Minimum number of keys in a B-tree page. |
| `dbsync` | If true, every flush calls `db->sync` to flush pages to disk. |
| `debug` | Displays debugging messages in the log. |

Existing Berkeley DB configurations using `nolog`, `notxn`, or
`noprivate` keep their historical behavior. These names actually enable
the corresponding options. The driver logs a startup warning for each
legacy name used. Replace them with `log`, `txn`, and `private`,
respectively, to keep the same behavior without the warnings.

Existing Berkeley DB configurations may keep `onlycommitted` in
`dbflags` or `envflags`. New configurations can omit it.

## Version information

On NaviServer 5 and later, `ns_db info $handle` includes numeric
`clientversion` and `serverversion` values for comparisons within the same
backend, plus `clientversionstring` and `serverversionstring` for display.
The numeric fields retain their existing encodings; do not compare numbers
across different database engines. Consumers should prefer the string fields
for display and fall back to the numeric fields for older drivers.

LMDB and Berkeley DB are embedded engines, so their client and server
versions are identical. Numeric values use
`major * 1000000 + minor * 1000 + patch`; for example, LMDB 0.9.31 reports
`9031` and the display string `0.9.31`.

## Using the driver with ns_db

The syntax is `ns_db subcommand handle ?options? query`: the subcommand
comes before the handle, for example `ns_db dml $db "PUT VA\nVirginia"`.
The query is one of this driver's key/value commands, rather than SQL.

| `ns_db` subcommand | Use with this driver |
| --- | --- |
| `dml` | Execute commands that do not return rows: `PUT`, `DEL`, `BEGIN`, `COMMIT`, `ABORT`, `TRUNCATE`, and Berkeley DB's `COMPACT`. |
| `1row` | Execute `GET` when the key must exist; returns an `ns_set`, or raises an error if no row is returned. |
| `0or1row` | Execute `GET` when the key may be absent; returns an `ns_set`, or an empty string when no row is returned. |
| `select` / `getrow` | Execute `CURSOR` and iterate over its result set. `select` returns an `ns_set` reused by each `getrow` call. |
| `exec` | Low-level execution; returns `NS_DML` or `NS_ROWS`. For row results, use `bindrow` and `getrow`; the higher-level read commands above do this for you. |
| `flush` | Discard an unfinished result set. |
| `gethandle` / `releasehandle` | Explicitly acquire a handle from a pool and return it afterward. |
| `withhandle` | Acquire a handle for a Tcl script and return it automatically, including when the script raises an error. Requires a NaviServer build providing this subcommand. |

`GET` returns the value in the `data` field. `CURSOR` returns the key and
value as its first and second fields. Read or copy the results before releasing the handle. Free the
independent `ns_set` returned by `1row` or `0or1row` when finished.

With LMDB, `GET`, `CHECK`, and `CURSOR` read from a read-only snapshot:
reads do not wait for writers, and writers do not wait for reads.
`GET` and `CHECK` end their snapshot before returning. A `CURSOR` result
keeps its snapshot until it has been read to the end, is flushed with
`ns_db flush`, or the next command runs on the handle. While a snapshot
is held, LMDB cannot reuse pages freed by later writes, so read results
to the end or flush them, especially on handles kept for a long time.
Inside `BEGIN` ... `COMMIT`, reads use that transaction and see its
uncommitted changes.

By default each read begins a read-only transaction and aborts it when
the read ends, which releases its reader slot. With
`reusereadtransactions true`, a handle instead keeps its transaction
between reads in LMDB's reset state and renews it for the next read.
This avoids taking the reader-table lock on every read, which helps most
where that lock is slow, for example on macOS. A reset transaction holds
no snapshot, but it keeps the handle's reader slot until the handle is
closed, also while the handle is idle in its pool. Each handle that has
performed a read therefore occupies one slot, however few queries are
running: `maxreaders` must cover the `connections` of all pools sharing
the environment, plus other processes reading it.

### Scoped handle example

On NaviServer builds providing `withhandle` and the shared bind API, this
example stores and retrieves a value using the `lmdb` pool configured above.
Use `-pool bdb` for the Berkeley DB configuration.

```tcl
set key "user:123"
set value [dict create name Alice age 25 local 1]

set storedValue [ns_db withhandle -pool lmdb db {
    ns_db dml $db -bindvars {PUT :key :value}
    set row [ns_db 1row $db -bindvars {GET :key}]
    try {
        ns_set get $row data
    } finally {
        ns_set free $row
    }
}]
# storedValue contains the loaded dict.
```

`withhandle` manages the handle lifetime; it does not begin or commit a
transaction. Finish explicit transactions and consume results inside its body.
For older NaviServer builds, use `gethandle` and `releasehandle` with Tcl
`try`/`finally` for cleanup.

## Query language

The driver provides the following commands. The examples below assume `$db`
is a checked-out handle, such as the handle inside a `withhandle` body.

### Bind variables

Starting with release 0.4, on NaviServer builds with the shared bind API,
`GET`, `PUT[/flags]`, and `DEL` accept scalar text via `-bindvars`,
`-binddict`, or `-bindset`. To check the active driver, use
`ns_db bindinfo $db -types` and look for `scalar` in the result.
With one of those options, write each key or value as a separate,
whitespace-delimited operand. Each operand can be a whole `:name`
placeholder or a bare literal consisting of ASCII letters, digits,
`_`, `.`, `+`, or `-` (with no consecutive hyphens). Bind values
containing spaces, quotes, delimiters, or other special characters.

```tcl
set key 123
set value [dict create name Alice age 25 local 1]
ns_db dml $db -bindvars {PUT 123 :value}
set row [ns_db 1row $db -bindvars {GET :key}]
ns_db dml $db -bindvars {DEL :key}
```

The configured `delimiter` is used only for the legacy `PUT` syntax
without binding options. With binding, the driver stores each operand
as text using the same encoding and terminating NUL as legacy writes.
Empty strings are supported; NULL, binary, and collection bindings are
not supported. A dict is stored as a single value without interpreting
its keys or contents.

### PUT

```text
PUT key\ndata
PUT/a key\ndata
PUT/d key\ndata
PUT/o key\ndata
PUT/ad key\ndata
PUT/ao key\ndata
PUT/do key\ndata
PUT/ado key\ndata
```

Adds or updates a key/data pair. The key and data are separated by a newline
(`\n`) by default; configure a different separator with the `delimiter` parameter.

The `PUT/flags` form accepts any combination of these flags:

| Flag | Berkeley DB flag |
| --- | --- |
| `a` | `DB_APPEND` |
| `d` | `DB_NODUPDATA` |
| `o` | `DB_NOOVERWRITE` |

Example:

```tcl
ns_db dml $db "PUT VA\nVirginia"
ns_db dml $db "PUT VT\nVermont"
ns_db dml $db "PUT NY\nNew York"
ns_db dml $db "PUT/a NY\nNew York City"
```

### DEL

```text
DEL key
```

Deletes a key/data pair.

Example:

```tcl
ns_db dml $db "DEL NY"
```

### GET

```text
GET key
```

Retrieves data for the specified key.

Example:

```tcl
set row [ns_db 0or1row $db "GET VA"]
if {$row ne ""} {
    try {
        set result [ns_set get $row data]
    } finally {
        ns_set free $row
    }
}
```

### CURSOR

```text
CURSOR [key]
```

Retrieves all or matching records. If a key is supplied, the cursor starts at the nearest matching record greater than or equal to that key.

Example:

```tcl
set result ""
set query [ns_db select $db "CURSOR V"]
while { [ns_db getrow $db $query] } {
  set row ""
  for { set i 0 } { $i < [ns_set size $query] } { incr i } {
    lappend row [ns_set value $query $i]
  }
  lappend result $row
}
```

### BEGIN

```text
BEGIN
```

Starts a transaction. Subsequent reads and writes on that handle use it
until `COMMIT` or `ABORT`.

For Berkeley DB, enable `txn` in `envflags` (for example, `log,txn`).
When `txn` is enabled, writes outside an explicit transaction commit
automatically. Environments without `txn` continue to use non-transactional
operations.

With either backend, `ns_db flush` discards the current result and leaves
the transaction open. Use `ABORT` to roll it back explicitly. Returning
the handle to the pool also rolls back uncommitted changes.

Example:

```tcl
ns_db dml $db "BEGIN"
```

### COMMIT

```text
COMMIT
```

Commits a transaction.

Example:

```tcl
ns_db dml $db "COMMIT"
```

### ABORT

```text
ABORT
```

Aborts a transaction.

Example:

```tcl
ns_db dml $db "ABORT"
```

### COMPACT

```text
COMPACT
```

Compacts Berkeley DB B-tree and Recno access method databases. LMDB does not
implement this command; it logs a warning and performs no compaction.

Example:

```tcl
ns_db dml $db "COMPACT"
```

### TRUNCATE

```text
TRUNCATE
```

Empties the database.

Example:

```tcl
ns_db dml $db "TRUNCATE"
```

## Debugging

Enable the `Debug(bdb)` severity:

```tcl
ns_logctl severity Debug(bdb) on
```

## Licensing

This project is licensed under the Mozilla Public License, v. 2.0.
A copy of the MPL can be obtained from https://mozilla.org/MPL/2.0/.

## Authors

- **Vlad Seryakov** — <vlad@crystalballinc.com>
- **Gustaf Neumann** — <neumann@wu-wien.ac.at>
