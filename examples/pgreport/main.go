// Command pgreport measures refset against a real PostgreSQL: how long
// loading and reloading take through pgsource and through a ReloadSource
// over the application's own SQL (the dbrows pattern), and what N replicas
// do to the database (connections, idle polling, NOTIFY fan-out, startup).
//
// It prints Markdown. Run it through make, which starts a dedicated
// Postgres container with fixed settings and removes it afterwards:
//
//	make pgreport
//	make pgreport PGREPORT_FLAGS='-sizes 100000 -replicas 1,10'
//
// Replicas run in this one process, each with its own connection pool and
// LISTEN connection, as separate services would. Their CPU therefore shares
// this machine with Postgres; fan-out times include that contention.
package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"os"
	"os/exec"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

type config struct {
	url         string
	container   string
	sizes       []int
	largeSizes  []int
	replicas    []int
	replicaRows int
	sections    map[string]bool
	runs        int
	changes     int
	idle        time.Duration
}

func main() {
	var c config
	var sizes, large, replicas, sections string
	flag.StringVar(&c.url, "url", envOr("REFSET_PGREPORT_URL", "postgres://refset:refset@localhost:55433/refset?sslmode=disable"), "Postgres URL")
	flag.StringVar(&c.container, "container", "refset-pgreport", "Docker container running Postgres, for its CPU use (empty: not measured)")
	flag.StringVar(&sizes, "sizes", "100000,1000000", "row counts for the load and reload sections")
	flag.BoolVar(&pgxDefaultPing, "pgx-default-ping", false, "keep pgxpool's default ShouldPing (ping connections idle over 1 s) instead of the examples' 10 s")
	flag.StringVar(&large, "large-sizes", "1000000,10000000", "row counts for the large-datasets section (narrow rows)")
	flag.StringVar(&replicas, "replicas", "1,10,50", "replica counts for the replicas section")
	flag.IntVar(&c.replicaRows, "replica-rows", 100_000, "rows in the dataset the replicas follow")
	flag.StringVar(&sections, "sections", "load,reload,replicas,large", "sections to run: load, reload, replicas, large")
	flag.IntVar(&c.runs, "runs", 3, "repetitions of each load measurement (the median is reported)")
	flag.IntVar(&c.changes, "changes", 20, "changes per propagation measurement")
	flag.DurationVar(&c.idle, "idle", 30*time.Second, "how long to watch idle replicas")
	flag.Parse()

	var err error
	if c.sizes, err = ints(sizes); err != nil {
		log.Fatal(err)
	}
	if c.largeSizes, err = ints(large); err != nil {
		log.Fatal(err)
	}
	if c.replicas, err = ints(replicas); err != nil {
		log.Fatal(err)
	}
	c.sections = map[string]bool{}
	for _, s := range strings.Split(sections, ",") {
		c.sections[strings.TrimSpace(s)] = true
	}
	if err := run(context.Background(), c); err != nil {
		log.Fatal(err)
	}
}

func run(ctx context.Context, c config) error {
	admin, err := newPool(ctx, c.url, "pgreport-admin", 4)
	if err != nil {
		return err
	}
	defer admin.Close()
	if err := header(ctx, admin, c); err != nil {
		return err
	}
	pg := &postgres{admin: admin, container: c.container}

	if c.sections["load"] {
		if err := loadSection(ctx, c, pg); err != nil {
			return fmt.Errorf("load: %w", err)
		}
	}
	if c.sections["reload"] {
		if err := reloadSection(ctx, c, pg); err != nil {
			return fmt.Errorf("reload: %w", err)
		}
	}
	if c.sections["replicas"] {
		if err := replicaSection(ctx, c, pg); err != nil {
			return fmt.Errorf("replicas: %w", err)
		}
	}
	if c.sections["large"] {
		if err := largeSection(ctx, c, pg); err != nil {
			return fmt.Errorf("large: %w", err)
		}
	}
	return nil
}

func header(ctx context.Context, admin *pgxpool.Pool, c config) error {
	var pgVersion, shared, maxConn string
	if err := admin.QueryRow(ctx, `SELECT current_setting('server_version'), current_setting('shared_buffers'), current_setting('max_connections')`).
		Scan(&pgVersion, &shared, &maxConn); err != nil {
		return err
	}
	fmt.Println("# refset pgreport")
	fmt.Println()
	fmt.Printf("%s, %s/%s, %d CPUs. PostgreSQL %s (shared_buffers %s, max_connections %s)", runtime.Version(), runtime.GOOS, runtime.GOARCH, runtime.NumCPU(), pgVersion, shared, maxConn)
	if c.container != "" {
		if out, err := exec.Command("docker", "info", "--format", "{{.NCPU}} CPUs, {{.MemTotal}} bytes").Output(); err == nil {
			fmt.Printf(", in Docker (%s)", strings.TrimSpace(string(out)))
		}
	}
	ping := "pools ping connections idle over 10 s"
	if pgxDefaultPing {
		ping = "pools use pgxpool's default ping (idle over 1 s)"
	}
	fmt.Printf(". %s. %s\n", ping, time.Now().Format(time.DateOnly))
	return nil
}

func envOr(name, def string) string {
	if v := os.Getenv(name); v != "" {
		return v
	}
	return def
}

func ints(s string) ([]int, error) {
	var out []int
	for _, f := range strings.Split(s, ",") {
		n, err := strconv.Atoi(strings.TrimSpace(f))
		if err != nil || n <= 0 {
			return nil, fmt.Errorf("bad count %q", f)
		}
		out = append(out, n)
	}
	return out, nil
}

// pgxDefaultPing keeps pgxpool's default ShouldPing; see newPool.
var pgxDefaultPing bool

func newPool(ctx context.Context, url, app string, maxConns int32) (*pgxpool.Pool, error) {
	cfg, err := pgxpool.ParseConfig(url)
	if err != nil {
		return nil, err
	}
	cfg.ConnConfig.RuntimeParams["application_name"] = app
	cfg.MaxConns = maxConns
	if !pgxDefaultPing {
		// As the Postgres examples do: ping only connections idle for over
		// 10 s, so a 1 s poll isn't preceded by a ping.
		cfg.ShouldPing = func(_ context.Context, p pgxpool.ShouldPingParams) bool { return p.IdleDuration > 10*time.Second }
	}
	return pgxpool.NewWithConfig(ctx, cfg)
}

func median(ds []time.Duration) time.Duration {
	s := slices.Clone(ds)
	slices.Sort(s)
	return s[len(s)/2]
}

func pct(ds []time.Duration, p float64) time.Duration {
	s := slices.Clone(ds)
	slices.Sort(s)
	i := int(p * float64(len(s)-1))
	return s[i]
}

func dur(d time.Duration) string {
	switch {
	case d >= time.Second:
		return fmt.Sprintf("%.2f s", d.Seconds())
	case d >= time.Millisecond:
		return fmt.Sprintf("%.1f ms", float64(d)/float64(time.Millisecond))
	default:
		return fmt.Sprintf("%.0f µs", float64(d)/float64(time.Microsecond))
	}
}

func count(n int) string {
	switch {
	case n >= 1_000_000 && n%1_000_000 == 0:
		return fmt.Sprintf("%dM", n/1_000_000)
	case n >= 1_000 && n%1_000 == 0:
		return fmt.Sprintf("%dk", n/1_000)
	}
	return strconv.Itoa(n)
}

func mb(b int64) string { return fmt.Sprintf("%.0f MB", float64(b)/1e6) }
