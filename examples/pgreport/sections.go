package main

import (
	"context"
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/azbyluthfan/refset"
	"github.com/azbyluthfan/refset/examples/pgsource"
)

// loadResult is what loading one table took.
type loadResult struct {
	tableSize, fileSize                    int64
	query, viaPg, viaReload, save, viaFile time.Duration
	heldPerRow                             float64 // Go heap the pgsource dataset holds, per row
}

// measureLoad times a full load of table: the query alone, Open through
// pgsource and through a ReloadSource, and Save and Open through a
// SnapshotFile. Each is the median of c.runs.
func measureLoad[V any](ctx context.Context, c config, pg *postgres, pool *pgxpool.Pool, dir string, kind rowKind[V], table string, n int) (loadResult, error) {
	var r loadResult
	var err error
	if err = fill(ctx, pg.admin, kind, table, n); err != nil {
		return r, err
	}
	if r.tableSize, err = pg.tableSize(ctx, table); err != nil {
		return r, err
	}
	src, err := pgsource.NewSource(pool, nil, pgTable(kind, table))
	if err != nil {
		return r, err
	}
	opts := refset.Options{PollInterval: time.Hour}
	var query, viaPg, viaReload, save, viaFile []time.Duration
	path := filepath.Join(dir, table+".snap")
	for range c.runs {
		runtime.GC()
		t := time.Now()
		if err := queryOnly(ctx, pool, kind, table); err != nil {
			return r, err
		}
		query = append(query, time.Since(t))

		before := heapInUse()
		d, took, err := timedOpen(ctx, src, opts)
		if err != nil {
			return r, err
		}
		viaPg = append(viaPg, took)
		r.heldPerRow = float64(heapInUse()-before) / float64(n)

		t = time.Now()
		f := &refset.SnapshotFile[int64, V]{Source: src, Path: path}
		if err := f.Save(d.Snapshot()); err != nil {
			return r, err
		}
		save = append(save, time.Since(t))
		_ = d.Close()
		if st, err := os.Stat(path); err == nil {
			r.fileSize = st.Size()
		}

		d, took, err = timedOpen(ctx, refset.Source[int64, V](f), opts)
		if err != nil {
			return r, err
		}
		viaFile = append(viaFile, took)
		if d.Stats().Reloads != 0 {
			return r, fmt.Errorf("the snapshot file wasn't used")
		}
		_ = d.Close()

		d, took, err = timedOpen(ctx, reloadSource(pool, kind, table), opts)
		if err != nil {
			return r, err
		}
		viaReload = append(viaReload, took)
		_ = d.Close()
	}
	r.query, r.viaPg, r.viaReload, r.save, r.viaFile = median(query), median(viaPg), median(viaReload), median(save), median(viaFile)
	return r, nil
}

const loadColumns = "| Rows | Table on disk | Query only | `Open`, pgsource | `Open`, ReloadSource | SnapshotFile `Save` | `Open` from SnapshotFile | File size |"

func (r loadResult) cells(n int) string {
	return fmt.Sprintf("| %s | %s | %s | %s | %s | %s | %s | %s |", count(n), mb(r.tableSize),
		dur(r.query), dur(r.viaPg), dur(r.viaReload), dur(r.save), dur(r.viaFile), mb(r.fileSize))
}

func loadSetup(ctx context.Context, c config) (*pgxpool.Pool, string, func(), error) {
	pool, err := newPool(ctx, c.url, "pgreport-load", 4)
	if err != nil {
		return nil, "", nil, err
	}
	dir, err := os.MkdirTemp("", "pgreport")
	if err != nil {
		pool.Close()
		return nil, "", nil, err
	}
	return pool, dir, func() { pool.Close(); _ = os.RemoveAll(dir) }, nil
}

// loadSection measures loads of the wide row at each size.
func loadSection(ctx context.Context, c config, pg *postgres) error {
	fmt.Println()
	fmt.Println("## Loading a dataset")
	fmt.Println()
	fmt.Printf("Rows of %s. Median of %d runs. \"Query only\" reads and scans every row in one REPEATABLE READ transaction and keeps nothing: the source's share of a load. `Open` adds building the dataset; pgsource and the ReloadSource scan rows with the same function. The SnapshotFile is saved from the pgsource dataset and opened over it, which also checks with Postgres that it can catch up.\n\n", "`"+wideRows.label+"`", c.runs)
	fmt.Println(loadColumns)
	fmt.Println("|---|---|---|---|---|---|---|---|")
	pool, dir, done, err := loadSetup(ctx, c)
	if err != nil {
		return err
	}
	defer done()
	for _, n := range c.sizes {
		r, err := measureLoad(ctx, c, pg, pool, dir, wideRows, fmt.Sprintf("pgreport_%d", n), n)
		if err != nil {
			return err
		}
		fmt.Println(r.cells(n))
	}
	return nil
}

// largeSection measures loads and full reloads of the narrow row, up to
// sizes the wide row would need too much memory for on a small machine.
func largeSection(ctx context.Context, c config, pg *postgres) error {
	fmt.Println()
	fmt.Println("## Large datasets")
	fmt.Println()
	fmt.Printf("Rows of %s, measured as in \"Loading a dataset\". Full reloads: a one-row change through a ReloadSource, and a reload marker through pgsource, each followed by `GetAtLeast` for its version; median of %d. Memory is the Go heap the pgsource dataset holds, per row.\n\n", "`"+narrowRows.label+"`", c.runs)
	fmt.Println(loadColumns + " Full reload, ReloadSource | Full reload, pgsource | Memory per row |")
	fmt.Println("|---|---|---|---|---|---|---|---|---|---|---|")
	pool, dir, done, err := loadSetup(ctx, c)
	if err != nil {
		return err
	}
	defer done()
	for _, n := range c.largeSizes {
		table := fmt.Sprintf("pgreport_narrow_%d", n)
		r, err := measureLoad(ctx, c, pg, pool, dir, narrowRows, table, n)
		if err != nil {
			return err
		}
		viaReload, viaMarker, err := measureFullReloads(ctx, c, pg, pool, narrowRows, table, n)
		if err != nil {
			return err
		}
		fmt.Printf("%s %s | %s | %.0f B |\n", r.cells(n), dur(viaReload), dur(viaMarker), r.heldPerRow)
	}
	return nil
}

// measureFullReloads times a full reload through a ReloadSource and through
// pgsource's reload marker, each from commit to GetAtLeast returning.
func measureFullReloads[V any](ctx context.Context, c config, pg *postgres, pool *pgxpool.Pool, kind rowKind[V], table string, n int) (time.Duration, time.Duration, error) {
	quiet := refset.Options{PollInterval: time.Hour, WaitBound: 5 * time.Minute}
	src, err := pgsource.NewSource(pool, nil, pgTable(kind, table))
	if err != nil {
		return 0, 0, err
	}
	var viaReload, viaMarker []time.Duration
	d, err := refset.Open(ctx, reloadSource(pool, kind, table), quiet)
	if err != nil {
		return 0, 0, err
	}
	for i := range c.runs {
		id := int64(1 + i*(n/c.runs))
		v, err := changeApp(ctx, pg.admin, table, id)
		if err != nil {
			return 0, 0, err
		}
		runtime.GC()
		t := time.Now()
		if _, _, err := d.GetAtLeast(ctx, id, v); err != nil {
			return 0, 0, err
		}
		viaReload = append(viaReload, time.Since(t))
	}
	_ = d.Close()
	d, err = refset.Open(ctx, src, quiet)
	if err != nil {
		return 0, 0, err
	}
	defer func() { _ = d.Close() }()
	for range c.runs {
		vs, err := pgsource.Write(ctx, pg.admin, func(tx *pgsource.Tx) error { return tx.LogReloadAll(table) }, table)
		if err != nil {
			return 0, 0, err
		}
		runtime.GC()
		t := time.Now()
		if _, _, err := d.GetAtLeast(ctx, 1, vs.Get(table)); err != nil {
			return 0, 0, err
		}
		viaMarker = append(viaMarker, time.Since(t))
	}
	return median(viaReload), median(viaMarker), nil
}

func heapInUse() uint64 {
	runtime.GC()
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	return m.HeapAlloc
}

func queryOnly[V any](ctx context.Context, pool *pgxpool.Pool, kind rowKind[V], table string) error {
	tx, err := pool.BeginTx(ctx, readOnlyRR)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	rows, err := tx.Query(ctx, `SELECT `+kind.columns+` FROM `+table)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		if _, err := kind.scan(rows); err != nil {
			return err
		}
	}
	return rows.Err()
}

func timedOpen[V any](ctx context.Context, src refset.Source[int64, V], opts refset.Options) (*refset.Dataset[int64, V], time.Duration, error) {
	runtime.GC()
	t := time.Now()
	d, err := refset.Open(ctx, src, opts)
	return d, time.Since(t), err
}

// reloadSection times how long a committed change takes to reach a replica
// at each size, by each path.
func reloadSection(ctx context.Context, c config, pg *postgres) error {
	fmt.Println()
	fmt.Println("## Changes and reloads")
	fmt.Println()
	fmt.Printf("Time from a writer's commit to the replica serving the change, %d changes per row (5 for the full reloads), one at a time. pgsource re-reads only the changed row; a ReloadSource reloads the whole table on any change; a reload marker (`LogReloadAll`) makes pgsource reload too.\n\n", c.changes)
	fmt.Println("| Rows | Change, path | p50 | max |")
	fmt.Println("|---|---|---|---|")
	pool, err := newPool(ctx, c.url, "pgreport-reload", 8)
	if err != nil {
		return err
	}
	defer pool.Close()
	listener := pgsource.NewListener(pool, nil)
	defer listener.Close()

	for _, n := range c.sizes {
		table := fmt.Sprintf("pgreport_%d", n)
		if err := fill(ctx, pg.admin, wideRows, table, n); err != nil {
			return err
		}
		notified, err := pgsource.NewSource(pool, listener, pgTable(wideRows, table))
		if err != nil {
			return err
		}
		polled, err := pgsource.NewSource(pool, nil, pgTable(wideRows, table))
		if err != nil {
			return err
		}
		dNotify, err := refset.Open(ctx, notified, refset.Options{})
		if err != nil {
			return err
		}
		quiet := refset.Options{PollInterval: time.Hour, WaitBound: time.Minute}
		dRYW, err := refset.Open(ctx, polled, quiet)
		if err != nil {
			return err
		}
		dReload, err := refset.Open(ctx, reloadSource(pool, wideRows, table), quiet)
		if err != nil {
			return err
		}
		rng := rand.New(rand.NewPCG(uint64(n), 1)) //nolint:gosec // which rows to change
		pick := func() int64 { return 1 + rng.Int64N(int64(n)) }
		rows := []struct {
			name  string
			times int
			step  func() (time.Duration, error)
		}{
			{"one row, pgsource, NOTIFY", c.changes, func() (time.Duration, error) {
				v, err := change(ctx, pg.admin, table, pick())
				t := time.Now()
				for err == nil && dNotify.Version() < v {
					runtime.Gosched()
				}
				return time.Since(t), err
			}},
			{"one row, pgsource, read-your-writes `GetAtLeast`", c.changes, func() (time.Duration, error) {
				id := pick()
				v, err := change(ctx, pg.admin, table, id)
				if err != nil {
					return 0, err
				}
				t := time.Now()
				_, _, err = dRYW.GetAtLeast(ctx, id, v)
				return time.Since(t), err
			}},
			{"one row, ReloadSource (full reload), `GetAtLeast`", 5, func() (time.Duration, error) {
				id := pick()
				v, err := changeApp(ctx, pg.admin, table, id)
				if err != nil {
					return 0, err
				}
				t := time.Now()
				_, _, err = dReload.GetAtLeast(ctx, id, v)
				return time.Since(t), err
			}},
			{"reload marker, pgsource (full reload), `GetAtLeast`", 5, func() (time.Duration, error) {
				vs, err := pgsource.Write(ctx, pg.admin, func(tx *pgsource.Tx) error { return tx.LogReloadAll(table) }, table)
				if err != nil {
					return 0, err
				}
				t := time.Now()
				_, _, err = dRYW.GetAtLeast(ctx, 1, vs.Get(table))
				return time.Since(t), err
			}},
		}
		for _, r := range rows {
			var ds []time.Duration
			for range r.times {
				d, err := r.step()
				if err != nil {
					return fmt.Errorf("%s: %w", r.name, err)
				}
				ds = append(ds, d)
				time.Sleep(20 * time.Millisecond)
			}
			fmt.Printf("| %s | %s | %s | %s |\n", count(n), r.name, dur(median(ds)), dur(pct(ds, 1)))
		}
		for _, d := range []*refset.Dataset[int64, Item]{dNotify, dRYW, dReload} {
			_ = d.Close()
		}
	}
	return nil
}

// replica is one simulated service: its own pool, LISTEN connection and
// dataset.
type replica struct {
	pool     *pgxpool.Pool
	listener *pgsource.Listener
	d        *refset.Dataset[int64, Item]
}

func (r *replica) close() {
	if r.d != nil {
		_ = r.d.Close()
	}
	r.listener.Close()
	r.pool.Close()
}

const replicaApp = "pgreport-replica"

// replicaSection starts N replicas of one dataset at once, then watches what
// they cost Postgres while idle and how long a change takes to reach all of
// them.
func replicaSection(ctx context.Context, c config, pg *postgres) error {
	table := "pgreport_replicas"
	if err := fill(ctx, pg.admin, wideRows, table, c.replicaRows); err != nil {
		return err
	}
	fmt.Println()
	fmt.Println("## Replicas on one database")
	fmt.Println()
	fmt.Printf("N replicas of a %s-row dataset, each with its own pool and a LISTEN connection through pgsource, default options (1 s poll interval). They start at the same moment, as after a deploy. Idle: no writes for %v. Fan-out: %d changes, one at a time, until every replica serves each one. Postgres CPU is its container's, as a share of one core.\n\n", count(c.replicaRows), c.idle, c.changes)
	fmt.Println("| Replicas | Connections | Startup, all loaded | Postgres CPU during startup | Idle transactions/s | Idle Postgres CPU | Fan-out p50 | Fan-out max |")
	fmt.Println("|---|---|---|---|---|---|---|---|")
	rng := rand.New(rand.NewPCG(3, 3)) //nolint:gosec // which rows to change
	for _, n := range c.replicas {
		before, err := pg.settledCounters(ctx)
		if err != nil {
			return err
		}
		reps, startup, err := startReplicas(ctx, c.url, table, n)
		if err != nil {
			for _, r := range reps {
				r.close()
			}
			return err
		}
		afterStart, err := pg.counters(ctx)
		if err != nil {
			return err
		}
		start := between(before, afterStart)

		// Backends report their transaction counts up to 10 s late: let the
		// startup's settle before the idle window opens, so they aren't
		// counted as idle polling.
		time.Sleep(statsLag)
		idleFrom, err := pg.freshCounters(ctx)
		if err != nil {
			return err
		}
		time.Sleep(c.idle)
		idleTo, err := pg.freshCounters(ctx)
		if err != nil {
			return err
		}
		idle := between(idleFrom, idleTo)
		// Counted after the idle period: each replica's LISTEN connection
		// and the pool connection its polls use are both open by then.
		conns, err := pg.connections(ctx, replicaApp)
		if err != nil {
			return err
		}

		var fan []time.Duration
		for range c.changes {
			v, err := change(ctx, pg.admin, table, 1+rng.Int64N(int64(c.replicaRows)))
			if err != nil {
				return err
			}
			t := time.Now()
			for _, r := range reps {
				for r.d.Version() < v {
					runtime.Gosched()
				}
			}
			fan = append(fan, time.Since(t))
			time.Sleep(100 * time.Millisecond)
		}
		for _, r := range reps {
			r.close()
		}
		fmt.Printf("| %d | %d | %s | %s CPU time | %.1f (%.2f per replica) | %s | %s | %s |\n",
			n, conns, dur(startup), dur(start.cpu), idle.xactsPerS, idle.xactsPerS/float64(n), idle.cpuString(), dur(median(fan)), dur(pct(fan, 1)))
	}
	return nil
}

func startReplicas(ctx context.Context, url, table string, n int) ([]*replica, time.Duration, error) {
	reps := make([]*replica, n)
	errs := make([]error, n)
	var wg sync.WaitGroup
	runtime.GC()
	t := time.Now()
	for i := range reps {
		wg.Go(func() {
			pool, err := newPool(ctx, url, replicaApp, 4)
			if err != nil {
				errs[i] = err
				return
			}
			r := &replica{pool: pool, listener: pgsource.NewListener(pool, nil)}
			reps[i] = r
			src, err := pgsource.NewSource(pool, r.listener, pgTable(wideRows, table))
			if err != nil {
				errs[i] = err
				return
			}
			r.d, errs[i] = refset.Open(ctx, src, refset.Options{})
		})
	}
	wg.Wait()
	took := time.Since(t)
	var out []*replica
	var first error
	for i, r := range reps {
		if r != nil {
			out = append(out, r)
		}
		if errs[i] != nil && first == nil {
			first = errs[i]
		}
	}
	return out, took, first
}
