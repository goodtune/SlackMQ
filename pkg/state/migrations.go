package state

import (
	"database/sql"
	"fmt"
)

// migrations is an ordered list of SQL migration statements.
// Each migration is applied in order on first run or upgrade.
var migrations = []string{
	`CREATE TABLE IF NOT EXISTS schema_version (version INTEGER PRIMARY KEY);`,
	`CREATE TABLE IF NOT EXISTS topics (
		channel_id   TEXT PRIMARY KEY,
		channel_name TEXT NOT NULL,
		created_at   TEXT NOT NULL,
		created_by   TEXT NOT NULL
	);`,
	`CREATE TABLE IF NOT EXISTS subscriptions (
		id              INTEGER PRIMARY KEY AUTOINCREMENT,
		topic_id        TEXT NOT NULL REFERENCES topics(channel_id),
		queue_id        TEXT NOT NULL,
		queue_name      TEXT NOT NULL,
		dlq_id          TEXT,
		dlq_name        TEXT,
		paused          INTEGER DEFAULT 0,
		created_at      TEXT NOT NULL,
		created_by      TEXT NOT NULL,
		UNIQUE(topic_id, queue_id)
	);`,
	`CREATE TABLE IF NOT EXISTS delivery_log (
		source_ts       TEXT NOT NULL,
		topic_id        TEXT NOT NULL,
		queue_id        TEXT NOT NULL,
		queue_ts        TEXT NOT NULL,
		attempt         INTEGER DEFAULT 1,
		status          TEXT DEFAULT 'delivered',
		claimed_by      TEXT,
		claimed_at      TEXT,
		resolved_at     TEXT,
		created_at      TEXT NOT NULL,
		PRIMARY KEY(source_ts, topic_id, queue_id)
	);`,
}

// RunMigrations applies all pending schema migrations to the database.
// It uses the schema_version table to track which migrations have been applied.
// Migrations are idempotent — running them multiple times is safe.
func RunMigrations(db *sql.DB) error {
	// Enable foreign keys.
	if _, err := db.Exec("PRAGMA foreign_keys = ON"); err != nil {
		return fmt.Errorf("enable foreign keys: %w", err)
	}

	// Apply the first migration (schema_version table) unconditionally.
	if _, err := db.Exec(migrations[0]); err != nil {
		return fmt.Errorf("create schema_version table: %w", err)
	}

	// Determine current version.
	var current int
	row := db.QueryRow("SELECT COALESCE(MAX(version), 0) FROM schema_version")
	if err := row.Scan(&current); err != nil {
		return fmt.Errorf("read schema version: %w", err)
	}

	// Apply any migrations newer than the current version.
	for i := current + 1; i < len(migrations); i++ {
		if _, err := db.Exec(migrations[i]); err != nil {
			return fmt.Errorf("migration %d: %w", i, err)
		}
		if _, err := db.Exec("INSERT INTO schema_version (version) VALUES (?)", i); err != nil {
			return fmt.Errorf("record migration %d: %w", i, err)
		}
	}

	return nil
}
