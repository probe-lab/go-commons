package db

import (
	"context"
	"database/sql"
	"embed"
	"path/filepath"
	"testing"
	"testing/fstest"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

//go:embed testdata/sqlite/*.sql
var sqliteTestMigrations embed.FS

func openTestSQLite(t *testing.T) *sql.DB {
	t.Helper()

	cfg := DefaultSQLiteConfig(filepath.Join(t.TempDir(), "test.db"))
	require.NoError(t, cfg.Validate())

	handle, err := cfg.OpenAndPing(context.Background())
	require.NoError(t, err)
	t.Cleanup(func() { _ = handle.Close() })

	return handle
}

func sqliteVersion(t *testing.T, handle *sql.DB, table string) int {
	t.Helper()

	var version int
	err := handle.QueryRow("SELECT version FROM " + table).Scan(&version)
	require.NoError(t, err)

	return version
}

func sqliteSchema(t *testing.T, handle *sql.DB) []string {
	t.Helper()

	rows, err := handle.Query("SELECT type || ' ' || name FROM sqlite_master ORDER BY type, name")
	require.NoError(t, err)
	defer func() { _ = rows.Close() }()

	var schema []string
	for rows.Next() {
		var entry string
		require.NoError(t, rows.Scan(&entry))
		schema = append(schema, entry)
	}
	require.NoError(t, rows.Err())

	return schema
}

func TestSQLiteConfig_Validate(t *testing.T) {
	tests := []struct {
		name    string
		cfg     *SQLiteConfig
		wantErr bool
	}{
		{name: "default", cfg: DefaultSQLiteConfig("data/nebula.db")},
		{name: "nil", cfg: nil, wantErr: true},
		{name: "empty path", cfg: DefaultSQLiteConfig(""), wantErr: true},
		{name: "query in path", cfg: DefaultSQLiteConfig("nebula.db?mode=ro"), wantErr: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := tt.cfg.Validate()
			if tt.wantErr {
				assert.Error(t, err)
				return
			}
			assert.NoError(t, err)
		})
	}
}

func TestSQLiteConfig_SourceName(t *testing.T) {
	cfg := &SQLiteConfig{Path: "/var/lib/nebula.db"}
	assert.Equal(t, "/var/lib/nebula.db", cfg.SourceName())

	cfg.Pragmas = []string{"foreign_keys(1)", "busy_timeout(5000)"}
	assert.Equal(t, "/var/lib/nebula.db?_pragma=foreign_keys%281%29&_pragma=busy_timeout%285000%29", cfg.SourceName())
}

func TestSQLiteConfig_OpenAndPing_pragmas(t *testing.T) {
	handle := openTestSQLite(t)

	var foreignKeys, busyTimeout int
	require.NoError(t, handle.QueryRow("PRAGMA foreign_keys").Scan(&foreignKeys))
	require.NoError(t, handle.QueryRow("PRAGMA busy_timeout").Scan(&busyTimeout))

	assert.Equal(t, 1, foreignKeys)
	assert.Equal(t, 5000, busyTimeout)
}

func TestSQLiteMigrationsConfig_Apply(t *testing.T) {
	ctx := context.Background()
	handle := openTestSQLite(t)

	cfg := DefaultSQLiteMigrationsConfig()
	cfg.MigrationsTable = "nebula_migrations"
	cfg.MigrationsDirectory = "testdata/sqlite"

	require.NoError(t, cfg.Apply(ctx, handle, sqliteTestMigrations))
	assert.Equal(t, 2, sqliteVersion(t, handle, "nebula_migrations"))

	// the handle stays open after Apply
	_, err := handle.ExecContext(ctx, "INSERT INTO peers (id, peer_id) VALUES (1, '12D3KooW')")
	require.NoError(t, err)

	schema := sqliteSchema(t, handle)

	// a second Apply changes nothing
	require.NoError(t, cfg.Apply(ctx, handle, sqliteTestMigrations))
	assert.Equal(t, 2, sqliteVersion(t, handle, "nebula_migrations"))
	assert.Equal(t, schema, sqliteSchema(t, handle))

	var peers int
	require.NoError(t, handle.QueryRowContext(ctx, "SELECT count(*) FROM peers").Scan(&peers))
	assert.Equal(t, 1, peers)
}

func TestSQLiteMigrationsConfig_Apply_twoTables(t *testing.T) {
	ctx := context.Background()
	handle := openTestSQLite(t)

	first := &SQLiteMigrationsConfig{MigrationsTable: "first_migrations", MigrationsDirectory: "testdata/sqlite"}
	require.NoError(t, first.Apply(ctx, handle, sqliteTestMigrations))

	second := &SQLiteMigrationsConfig{MigrationsTable: "second_migrations"}
	secondFS := fstest.MapFS{
		"migrations/000001_crawls.up.sql": {Data: []byte("CREATE TABLE crawls (id INTEGER PRIMARY KEY);")},
	}
	require.NoError(t, second.Apply(ctx, handle, secondFS))

	assert.Equal(t, 2, sqliteVersion(t, handle, "first_migrations"))
	assert.Equal(t, 1, sqliteVersion(t, handle, "second_migrations"))

	// each table keeps its own version when both run again
	require.NoError(t, first.Apply(ctx, handle, sqliteTestMigrations))
	require.NoError(t, second.Apply(ctx, handle, secondFS))

	assert.Equal(t, 2, sqliteVersion(t, handle, "first_migrations"))
	assert.Equal(t, 1, sqliteVersion(t, handle, "second_migrations"))
}

func TestSQLiteMigrationsConfig_Apply_emptyTable(t *testing.T) {
	handle := openTestSQLite(t)

	cfg := &SQLiteMigrationsConfig{}
	assert.Error(t, cfg.Apply(context.Background(), handle, sqliteTestMigrations))
}
