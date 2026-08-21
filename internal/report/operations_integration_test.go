package report

import (
	"context"
	"fmt"
	"net/url"
	"os"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"go-base/internal/auth"
	"go-base/internal/store"
)

var reportDatabaseSequence atomic.Uint64

func reportTestDatabase(t *testing.T) *store.Database {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	t.Cleanup(cancel)
	baseURL := os.Getenv("TEST_DATABASE_URL")
	if baseURL == "" {
		baseURL = "postgres://farm:farm@127.0.0.1:55432/farm?sslmode=disable"
	}
	adminConfig, err := pgxpool.ParseConfig(baseURL)
	if err != nil {
		t.Fatal(err)
	}
	adminConfig.ConnConfig.Database = "postgres"
	admin, err := pgxpool.NewWithConfig(ctx, adminConfig)
	if err != nil {
		t.Fatal(err)
	}
	name := fmt.Sprintf("herdcycle_report_%d_%d", time.Now().UnixNano(), reportDatabaseSequence.Add(1))
	identifier := pgx.Identifier{name}.Sanitize()
	if _, err := admin.Exec(ctx, "CREATE DATABASE "+identifier); err != nil {
		admin.Close()
		t.Fatal(err)
	}
	appURL, err := url.Parse(baseURL)
	if err != nil {
		t.Fatal(err)
	}
	appURL.Path = "/" + name
	database, err := store.Open(ctx, appURL.String())
	if err != nil {
		t.Fatal(err)
	}
	if err := database.Bootstrap(ctx); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		database.Close()
		dropCtx, dropCancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer dropCancel()
		_, _ = admin.Exec(dropCtx, "DROP DATABASE "+identifier+" WITH (FORCE)")
		admin.Close()
	})
	return database
}

func TestOperationsSnapshotExcludesSessionsThatCannotAuthenticate(t *testing.T) {
	database := reportTestDatabase(t)
	ctx := context.Background()
	issuedAt := time.Unix(1_700_000_000, 0).UTC()
	repository := store.AuthRepository{DB: database}
	longLived := auth.Service{Repo: repository, TTL: 4 * time.Hour, Now: func() time.Time { return issuedAt }}

	if _, _, err := longLived.Login(ctx, "demo", "manager@herd.local", "manager-pass"); err != nil {
		t.Fatal(err)
	}
	if _, _, err := longLived.Login(ctx, "demo", "operator@herd.local", "operator-pass"); err != nil {
		t.Fatal(err)
	}
	_, environmentToken, err := longLived.Login(ctx, "demo", "environment@herd.local", "environment-pass")
	if err != nil {
		t.Fatal(err)
	}
	_, environmentSession, err := longLived.Authenticate(ctx, environmentToken)
	if err != nil {
		t.Fatal(err)
	}
	if err := longLived.Logout(ctx, environmentSession); err != nil {
		t.Fatal(err)
	}
	expiring := auth.Service{Repo: repository, TTL: 30 * time.Minute, Now: func() time.Time { return issuedAt }}
	if _, _, err := expiring.Login(ctx, "demo", "manager@herd.local", "manager-pass"); err != nil {
		t.Fatal(err)
	}
	if _, err := database.Pool.Exec(ctx, `UPDATE users SET disabled=true WHERE tenant_id='demo' AND id='op-1'`); err != nil {
		t.Fatal(err)
	}

	snapshot, err := (Builder{DB: database}).Snapshot(ctx, "demo", issuedAt.Add(time.Hour))
	if err != nil {
		t.Fatal(err)
	}
	if snapshot.ActiveSessions != 1 {
		t.Fatalf("active sessions = %d, want only the usable manager session", snapshot.ActiveSessions)
	}
}
