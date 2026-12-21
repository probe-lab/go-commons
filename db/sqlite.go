package db

import (
	"context"
	"database/sql"
	"fmt"
	"io/fs"
	"log/slog"
	"net/url"
	"strings"

	"github.com/golang-migrate/migrate/v4"
	"github.com/golang-migrate/migrate/v4/database"
	msqlite "github.com/golang-migrate/migrate/v4/database/sqlite"
	"github.com/golang-migrate/migrate/v4/source/iofs"
	"github.com/uptrace/opentelemetry-go-extra/otelsql"
	semconv "go.opentelemetry.io/otel/semconv/v1.27.0"
)

// sqliteDriverName is the database/sql driver that modernc.org/sqlite
// registers. The import of the golang-migrate sqlite driver registers it.
const sqliteDriverName = "sqlite"

// SQLiteConfig configures how [SQLiteConfig.OpenAndPing] opens a SQLite
// database file. The driver is modernc.org/sqlite, which needs no cgo.
type SQLiteConfig struct {
	// Path is the database file. SQLite creates it when it does not exist,
	// but not its parent directory.
	Path string

	// Pragmas run on every new connection of the pool, such as
	// "busy_timeout(5000)" or "journal_mode(WAL)".
	Pragmas []string
}

// DefaultSQLiteConfig returns a config for the file at path that turns on
// foreign key checks and waits up to five seconds for a locked database.
func DefaultSQLiteConfig(path string) *SQLiteConfig {
	return &SQLiteConfig{
		Path:    path,
		Pragmas: []string{"foreign_keys(1)", "busy_timeout(5000)"},
	}
}

func (cfg *SQLiteConfig) Validate() error {
	if cfg == nil {
		return fmt.Errorf("config is nil")
	}

	if cfg.Path == "" {
		return fmt.Errorf("path must not be empty")
	}

	if strings.Contains(cfg.Path, "?") {
		return fmt.Errorf("path must not contain '?'")
	}

	return nil
}

// SourceName returns the data source name for modernc.org/sqlite: the path,
// followed by one _pragma query parameter per pragma.
func (cfg *SQLiteConfig) SourceName() string {
	if len(cfg.Pragmas) == 0 {
		return cfg.Path
	}

	q := url.Values{"_pragma": cfg.Pragmas}

	return cfg.Path + "?" + q.Encode()
}

// OpenAndPing opens the database file, wraps the handle with OpenTelemetry
// instrumentation, and pings it.
func (cfg *SQLiteConfig) OpenAndPing(ctx context.Context) (*sql.DB, error) {
	slog.Info("Initializing database handle",
		"driver", sqliteDriverName,
		"path", cfg.Path,
	)

	handle, err := otelsql.Open(sqliteDriverName, cfg.SourceName(),
		otelsql.WithAttributes(semconv.DBSystemSqlite),
	)
	if err != nil {
		return nil, fmt.Errorf("opening %s database: %w", cfg.Path, err)
	}

	otelsql.ReportDBStatsMetrics(handle)

	if err = handle.PingContext(ctx); err != nil {
		_ = handle.Close()
		return nil, fmt.Errorf("pinging database: %w", err)
	}

	return handle, nil
}

// SQLiteMigrationsConfig configures how [SQLiteMigrationsConfig.Apply]
// migrates a SQLite database.
type SQLiteMigrationsConfig struct {
	// MigrationsTable is the table that records the applied version. Two
	// sets of migrations can share one database when each has its own table.
	MigrationsTable string

	// MigrationsDirectory is the directory inside the migrations filesystem
	// that holds the migration files. Empty means "migrations".
	MigrationsDirectory string
}

// DefaultSQLiteMigrationsConfig returns the golang-migrate defaults.
func DefaultSQLiteMigrationsConfig() *SQLiteMigrationsConfig {
	return &SQLiteMigrationsConfig{
		MigrationsTable:     msqlite.DefaultMigrationsTable,
		MigrationsDirectory: DefaultMigrationsDirectory,
	}
}

// Apply applies the migrations in the given filesystem to the database behind
// handle. The files are read from [SQLiteMigrationsConfig.MigrationsDirectory].
// Each migration file runs in its own transaction. The handle stays open.
func (cfg *SQLiteMigrationsConfig) Apply(ctx context.Context, handle *sql.DB, migrations fs.FS) error {
	if cfg.MigrationsTable == "" {
		return fmt.Errorf("migrations table must not be empty")
	}

	// WithInstance pings without a context.
	if err := handle.PingContext(ctx); err != nil {
		return fmt.Errorf("pinging database: %w", err)
	}

	mdriver, err := msqlite.WithInstance(handle, &msqlite.Config{
		MigrationsTable: cfg.MigrationsTable,
	})
	if err != nil {
		return fmt.Errorf("create migrate driver: %w", err)
	}

	dir := cfg.MigrationsDirectory
	if dir == "" {
		dir = DefaultMigrationsDirectory
	}

	migrationsDir, err := iofs.New(migrations, dir)
	if err != nil {
		return fmt.Errorf("create iofs migrations source: %w", err)
	}

	m, err := migrate.NewWithInstance("iofs", migrationsDir, sqliteDriverName, borrowedDriver{mdriver})
	if err != nil {
		_ = migrationsDir.Close()
		return fmt.Errorf("create migrate instance: %w", err)
	}

	defer func() {
		if srcErr, dbErr := m.Close(); srcErr != nil || dbErr != nil {
			slog.Warn("Failed closing migrations", "source_err", srcErr, "db_err", dbErr)
		}
	}()

	return up(m)
}

// borrowedDriver keeps a golang-migrate driver from closing a handle that
// belongs to the caller. The sqlite driver has no WithConnection, and its
// Close closes the whole pool.
type borrowedDriver struct {
	database.Driver
}

func (borrowedDriver) Close() error { return nil }
