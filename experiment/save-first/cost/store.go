package main

import (
	"context"
	"fmt"
	"log"
	"strconv"
	"strings"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/redis/go-redis/v9"
)

// stats are the counters of the store itself. saves and saveMs are what it measured for the writing of the commits.
type stats struct{ commits, saves, saveMs float64 }

type store interface {
	component() string
	historyRows(app, instance string) (int, error)
	oneCommit() error
	stats() stats
}

func openStore(name string) store {
	ctx := context.Background()
	switch name {
	case "redis":
		r := redisStore{redis.NewClient(&redis.Options{Addr: "127.0.0.1:6379"})}
		check(r.client.Ping(ctx).Err())
		return r
	case "postgres":
		pool, err := pgxpool.New(ctx, postgresURL)
		check(err)
		_, err = pool.Exec(ctx, "CREATE TABLE IF NOT EXISTS bench_commit (n bigint)")
		check(err)
		return postgresStore{pool}
	}
	log.Fatalf("unknown store %q", name)
	return nil
}

func component(kind, version string, metadata ...string) string {
	var b strings.Builder
	fmt.Fprintf(&b, "apiVersion: dapr.io/v1alpha1\nkind: Component\nmetadata:\n  name: statestore\nspec:\n  type: %s\n  version: %s\n  metadata:\n  - name: actorStateStore\n    value: \"true\"\n", kind, version)
	for i := 0; i < len(metadata); i += 2 {
		fmt.Fprintf(&b, "  - name: %s\n    value: %q\n", metadata[i], metadata[i+1])
	}
	return b.String()
}

func historyKey(app, instance string) string {
	return fmt.Sprintf("%s||dapr.internal.default.%s.workflow||%s||history-", app, app, instance)
}

type redisStore struct{ client *redis.Client }

func (redisStore) component() string {
	return component("state.redis", "v1", "redisHost", "127.0.0.1:6379", "redisPassword", "")
}

// Only the first row is looked up, so this is 0 or 1. A scan of all keys would load Redis.
func (r redisStore) historyRows(app, instance string) (int, error) {
	n, err := r.client.Exists(context.Background(), historyKey(app, instance)+"000000").Result()
	return int(n), err
}

func (r redisStore) oneCommit() error {
	return r.client.Eval(context.Background(), "return redis.call('SET', KEYS[1], '1')", []string{"bench-commit"}).Err()
}

// daprd sends every commit as one script, by its hash or in full.
func (r redisStore) stats() (s stats) {
	info, err := r.client.Info(context.Background(), "commandstats").Result()
	check(err)
	return redisStats(info)
}

func redisStats(info string) (s stats) {
	for line := range strings.Lines(info) {
		name, values, _ := strings.Cut(strings.TrimSpace(line), ":")
		if name != "cmdstat_eval" && name != "cmdstat_evalsha" {
			continue
		}
		for _, field := range strings.Split(values, ",") {
			key, value, _ := strings.Cut(field, "=")
			n, err := strconv.ParseFloat(value, 64)
			check(err)
			switch key {
			case "calls":
				s.commits, s.saves = s.commits+n, s.saves+n
			case "usec":
				s.saveMs += n / 1000
			}
		}
	}
	return s
}

const postgresURL = "host=127.0.0.1 port=5432 user=postgres password=example dbname=dapr"

type postgresStore struct{ pool *pgxpool.Pool }

func (postgresStore) component() string {
	return component("state.postgresql", "v2", "connectionString", postgresURL+" connect_timeout=10")
}

func (p postgresStore) historyRows(app, instance string) (n int, err error) {
	err = p.pool.QueryRow(context.Background(), "SELECT count(*) FROM state WHERE key = $1", historyKey(app, instance)+"000000").Scan(&n)
	return n, err
}

func (p postgresStore) oneCommit() error {
	_, err := p.pool.Exec(context.Background(), "INSERT INTO bench_commit VALUES (1)")
	return err
}

// Only a transaction that writes takes a number, so the next free number counts the commits.
func (p postgresStore) stats() (s stats) {
	check(p.pool.QueryRow(context.Background(), `SELECT pg_snapshot_xmax(pg_current_snapshot())::text::float8,
		wal_sync::float8, wal_sync_time FROM pg_stat_wal`).Scan(&s.commits, &s.saves, &s.saveMs))
	return s
}
