package main

import (
	"context"
	"errors"
	"fmt"
	"os/exec"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/azbyluthfan/refset"
	"github.com/azbyluthfan/refset/examples/pgsource"
)

// rowKind describes a row shape: its table, the columns read and how a row
// is scanned. pgsource and the ReloadSource scan with the same function, so
// they differ only in what refset does with the rows.
type rowKind[V any] struct {
	label   string
	create  string // column definitions
	values  string // the SELECT list over generate_series' g, for filling
	columns string
	scan    pgx.RowToFunc[V]
	key     func(V) int64
}

// Item is a typical reference row: a key, two short strings, a number and a
// timestamp.
type Item struct {
	ID        int64
	Name      string
	Plan      string
	Quota     int32
	UpdatedAt time.Time
}

var wideRows = rowKind[Item]{
	label:   "id, name, plan, quota, updated_at",
	create:  `id bigint PRIMARY KEY, name text NOT NULL, plan text NOT NULL, quota int NOT NULL, updated_at timestamptz NOT NULL`,
	values:  `g, 'user-' || g, (ARRAY['free','pro','team','enterprise'])[1 + g % 4], (g % 1000)::int, now()`,
	columns: `id, name, plan, quota, updated_at`,
	scan: func(r pgx.CollectableRow) (Item, error) {
		var i Item
		err := r.Scan(&i.ID, &i.Name, &i.Plan, &i.Quota, &i.UpdatedAt)
		return i, err
	},
	key: func(i Item) int64 { return i.ID },
}

// Narrow is a minimal reference row, such as a user's tier and quota.
type Narrow struct {
	ID    int64
	Tier  int16
	Quota int32
}

var narrowRows = rowKind[Narrow]{
	label:   "id, tier, quota",
	create:  `id bigint PRIMARY KEY, tier smallint NOT NULL, quota int NOT NULL`,
	values:  `g, (g % 4)::smallint, (g % 1000)::int`,
	columns: `id, tier, quota`,
	scan: func(r pgx.CollectableRow) (Narrow, error) {
		var n Narrow
		err := r.Scan(&n.ID, &n.Tier, &n.Quota)
		return n, err
	},
	key: func(n Narrow) int64 { return n.ID },
}

var readOnlyRR = pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly}

// fill (re)creates table with n rows of kind and an application version row
// for the ReloadSource, and gives pgsource's dataset a version.
func fill[V any](ctx context.Context, admin *pgxpool.Pool, kind rowKind[V], table string, n int) error {
	if err := pgsource.Migrate(ctx, admin); err != nil {
		return err
	}
	stmts := []string{
		`DROP TABLE IF EXISTS ` + table,
		`CREATE TABLE ` + table + ` (` + kind.create + `)`,
		fmt.Sprintf(`INSERT INTO %s SELECT %s FROM generate_series(1, %d) g`, table, kind.values, n),
		`VACUUM ANALYZE ` + table,
		`CREATE TABLE IF NOT EXISTS pgreport_versions (name text PRIMARY KEY, version bigint NOT NULL)`,
		`INSERT INTO pgreport_versions VALUES ('` + table + `', 1) ON CONFLICT (name) DO UPDATE SET version = 1`,
		`DELETE FROM refset_changelog WHERE dataset = '` + table + `'`,
		`DELETE FROM refset_versions WHERE dataset = '` + table + `'`,
	}
	for _, s := range stmts {
		if _, err := admin.Exec(ctx, s); err != nil {
			return fmt.Errorf("%.60s: %w", s, err)
		}
	}
	// A first version, so replicas start from a logged state.
	_, err := pgsource.Write(ctx, admin, func(tx *pgsource.Tx) error { return tx.LogReloadAll(table) }, table)
	return err
}

// pgTable is pgsource's description of table; the dataset has its name.
func pgTable[V any](kind rowKind[V], table string) pgsource.Table[int64, V] {
	return pgsource.Table[int64, V]{
		Dataset:     table,
		Query:       `SELECT ` + kind.columns + ` FROM ` + table,
		ByKeysQuery: `SELECT ` + kind.columns + ` FROM ` + table + ` WHERE id = ANY($1)`,
		Key:         kind.key,
		Scan:        kind.scan,
	}
}

// reloadSource is the dbrows pattern: the application's own query and a
// version row it bumps in the same transaction as each change.
func reloadSource[V any](pool *pgxpool.Pool, kind rowKind[V], table string) refset.Source[int64, V] {
	return &refset.ReloadSource[int64, V]{
		Dataset: table + "_reload",
		Load: func(ctx context.Context) (uint64, []V, error) {
			tx, err := pool.BeginTx(ctx, readOnlyRR)
			if err != nil {
				return 0, nil, err
			}
			defer func() { _ = tx.Rollback(ctx) }()
			v, err := appVersion(ctx, tx, table)
			if err != nil {
				return 0, nil, err
			}
			rows, err := scanAll(ctx, tx, kind, table)
			return v, rows, err
		},
		Version: func(ctx context.Context) (uint64, error) { return appVersion(ctx, pool, table) },
		Key:     kind.key,
	}
}

type queryer interface {
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

func appVersion(ctx context.Context, q queryer, table string) (uint64, error) {
	var v int64
	err := q.QueryRow(ctx, `SELECT version FROM pgreport_versions WHERE name = $1`, table).Scan(&v)
	return uint64(v), err //nolint:gosec // a version counter, never negative
}

// scanAll reads every row into structs, as an application's own data code
// would.
func scanAll[V any](ctx context.Context, q queryer, kind rowKind[V], table string) ([]V, error) {
	rows, err := q.Query(ctx, `SELECT `+kind.columns+` FROM `+table)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, kind.scan)
}

// change updates one row through pgsource.Write and returns the version.
func change(ctx context.Context, pool *pgxpool.Pool, table string, id int64) (uint64, error) {
	vs, err := pgsource.Write(ctx, pool, func(tx *pgsource.Tx) error {
		if _, err := tx.Exec(ctx, `UPDATE `+table+` SET quota = quota + 1 WHERE id = $1`, id); err != nil {
			return err
		}
		return tx.LogUpsert(table, strconv.FormatInt(id, 10))
	}, table)
	return vs.Get(table), err
}

// changeApp updates one row and bumps the application's version row, the
// dbrows writer.
func changeApp(ctx context.Context, pool *pgxpool.Pool, table string, id int64) (uint64, error) {
	var v int64
	err := pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `UPDATE `+table+` SET quota = quota + 1 WHERE id = $1`, id); err != nil {
			return err
		}
		return tx.QueryRow(ctx, `UPDATE pgreport_versions SET version = version + 1 WHERE name = $1 RETURNING version`, table).Scan(&v)
	})
	return uint64(v), err //nolint:gosec // a version counter, never negative
}

// postgres reads the server's activity counters and its container's CPU use.
type postgres struct {
	admin     *pgxpool.Pool
	container string
}

type pgCounters struct {
	at      time.Time
	xacts   int64         // transactions committed or rolled back in the database
	cpu     time.Duration // the Postgres container's CPU time
	haveCPU bool
}

func (p *postgres) counters(ctx context.Context) (pgCounters, error) {
	c := pgCounters{at: time.Now()}
	if err := p.admin.QueryRow(ctx,
		`SELECT xact_commit + xact_rollback FROM pg_stat_database WHERE datname = current_database()`).Scan(&c.xacts); err != nil {
		return c, err
	}
	if p.container != "" {
		cpu, err := containerCPU(p.container)
		if err != nil {
			return c, err
		}
		c.cpu, c.haveCPU = cpu, true
	}
	return c, nil
}

// statsLag is how late a backend may report its transaction counts to
// pg_stat_database: at most once a second while busy, within 10 s when idle
// (PGSTAT_IDLE_INTERVAL).
const statsLag = 11 * time.Second

// freshCounters reads the counters without the statistics snapshot this
// session may hold from an earlier read in the same transaction.
func (p *postgres) freshCounters(ctx context.Context) (pgCounters, error) {
	if _, err := p.admin.Exec(ctx, `SELECT pg_stat_clear_snapshot()`); err != nil {
		return pgCounters{}, err
	}
	return p.counters(ctx)
}

// settledCounters waits for backends to report, then reads the counters.
func (p *postgres) settledCounters(ctx context.Context) (pgCounters, error) {
	time.Sleep(statsLag)
	return p.freshCounters(ctx)
}

// usage describes what Postgres did between two readings.
type usage struct {
	wall      time.Duration
	xactsPerS float64
	cpuCores  float64 // CPU time / wall time
	cpu       time.Duration
	haveCPU   bool
}

func between(a, b pgCounters) usage {
	u := usage{wall: b.at.Sub(a.at)}
	u.xactsPerS = float64(b.xacts-a.xacts) / u.wall.Seconds()
	if a.haveCPU && b.haveCPU {
		u.cpu, u.haveCPU = b.cpu-a.cpu, true
		u.cpuCores = float64(u.cpu) / float64(u.wall)
	}
	return u
}

func (u usage) cpuString() string {
	if !u.haveCPU {
		return "n/a"
	}
	return fmt.Sprintf("%.0f%% of a core", 100*u.cpuCores)
}

func (p *postgres) connections(ctx context.Context, app string) (int, error) {
	var n int
	err := p.admin.QueryRow(ctx, `SELECT count(*) FROM pg_stat_activity WHERE application_name = $1`, app).Scan(&n)
	return n, err
}

func (p *postgres) tableSize(ctx context.Context, table string) (int64, error) {
	var n int64
	err := p.admin.QueryRow(ctx, `SELECT pg_total_relation_size($1::regclass)`, table).Scan(&n)
	return n, err
}

// containerCPU reads the container's cumulative CPU time from its cgroup.
func containerCPU(container string) (time.Duration, error) {
	out, err := exec.Command("docker", "exec", container, "cat", "/sys/fs/cgroup/cpu.stat").Output() //nolint:gosec // the container name is the operator's -container flag
	if err != nil {
		return 0, fmt.Errorf("reading %s's CPU use: %w", container, err)
	}
	for _, line := range strings.Split(string(out), "\n") {
		if v, ok := strings.CutPrefix(line, "usage_usec "); ok {
			us, err := strconv.ParseInt(strings.TrimSpace(v), 10, 64)
			return time.Duration(us) * time.Microsecond, err
		}
	}
	return 0, errors.New("no usage_usec in cpu.stat")
}
