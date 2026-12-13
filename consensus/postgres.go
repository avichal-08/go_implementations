package consensus

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"time"
	"unicode/utf8"

	_ "github.com/lib/pq"
)

type postgresStore struct {
	db    *sql.DB
	runID string
}

func openLocalPostgresConnection(port int) (*sql.DB, error) {
	dsn := fmt.Sprintf("host=127.0.0.1 port=%d user=raft password=raft-demo dbname=raft sslmode=disable connect_timeout=3", port)
	return sql.Open("postgres", dsn)
}

func (s *postgresStore) initialize(ctx context.Context) error {
	_, err := s.db.ExecContext(ctx, `
		CREATE TABLE IF NOT EXISTS raft_applied_entries (
			run_id TEXT NOT NULL,
			log_index INTEGER NOT NULL CHECK (log_index > 0),
			term INTEGER NOT NULL,
			command TEXT NOT NULL,
			setting_key TEXT NOT NULL,
			setting_value TEXT NOT NULL,
			PRIMARY KEY (run_id, log_index)
		)
	`)
	return err
}

func parseSetCommand(command string) (key, value string, err error) {
	fields := strings.Fields(command)
	if len(fields) != 3 || fields[0] != "set" || !utf8.ValidString(command) || strings.ContainsRune(command, '\x00') {
		return "", "", fmt.Errorf("command must have the form set <key> <value>")
	}
	return fields[1], fields[2], nil
}

func (s *postgresStore) apply(index int, entry logEntry) error {
	key, value, err := parseSetCommand(entry.command)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	result, err := s.db.ExecContext(ctx, `
		INSERT INTO raft_applied_entries (run_id, log_index, term, command, setting_key, setting_value)
		VALUES ($1, $2, $3, $4, $5, $6)
		ON CONFLICT (run_id, log_index) DO NOTHING
	`, s.runID, index, entry.term, entry.command, key, value)
	if err != nil {
		return err
	}
	inserted, err := result.RowsAffected()
	if err != nil || inserted > 0 {
		return err
	}
	// a write may have succeeded before its acknowledgement was lost
	var stored logEntry
	err = s.db.QueryRowContext(ctx, `
		SELECT term, command FROM raft_applied_entries WHERE run_id = $1 AND log_index = $2
	`, s.runID, index).Scan(&stored.term, &stored.command)
	if err != nil {
		return err
	}
	if stored != entry {
		return fmt.Errorf("index %d already contains a different entry", index)
	}
	return nil
}

func (s *postgresStore) settings(ctx context.Context) ([]string, error) {
	rows, err := s.db.QueryContext(ctx, `
		SELECT DISTINCT ON (setting_key) setting_key, setting_value
		FROM raft_applied_entries WHERE run_id = $1
		ORDER BY setting_key, log_index DESC
	`, s.runID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var settings []string
	for rows.Next() {
		var key, value string
		if err := rows.Scan(&key, &value); err != nil {
			return nil, err
		}
		settings = append(settings, key+"="+value)
	}
	return settings, rows.Err()
}
