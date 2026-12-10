package migrations

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"embed"
	"encoding/hex"
	"errors"
	"fmt"
	"io/fs"
	"sort"
	"strconv"
	"strings"
	"time"
)

//go:embed sql/*.sql
var embeddedSQL embed.FS

const (
	SchemaMigrationsTable = "sys_tx_participant_schema_migrations"
	migrationLockPrefix   = "sys_tx_participant_schema_migrations:"
)

var (
	ErrNilDB                        = errors.New("transaction/migrations: nil sql.DB")
	ErrChecksumMismatch             = errors.New("transaction/migrations: applied migration checksum mismatch")
	ErrPendingMigration             = errors.New("transaction/migrations: required migration has not been applied")
	ErrSchemaMigrationsTableMissing = errors.New("transaction/migrations: schema migrations table does not exist")
)

// Migration 描述一条嵌入式的参与方 SQL 迁移脚本。
type Migration struct {
	// Version 为递增整数迁移版本号。
	Version int
	// Name 为迁移脚本描述名称。
	Name string
	// SQL 为完整的迁移 DDL 脚本内容。
	SQL string
	// Checksum 为迁移 SQL 内容的十六进制 SHA-256 校验和。
	Checksum string
}

// AppliedMigration 描述数据库中已记录应用完成的迁移条目。
type AppliedMigration struct {
	// Version 为已应用的迁移版本号。
	Version int
	// Name 为已应用的迁移名称。
	Name string
	// Checksum 为应用时记录的 SQL SHA-256 校验和。
	Checksum string
	// AppliedAt 为迁移应用完成的时间戳。
	AppliedAt time.Time
}

var (
	cachedMigrations    []Migration
	cachedMigrationsErr error
)

func init() {
	cachedMigrations, cachedMigrationsErr = loadEmbeddedMigrations()
}

// Migrations 返回按版本号升序排列的参与方内置迁移清单。
func Migrations() ([]Migration, error) {
	if cachedMigrationsErr != nil {
		return nil, cachedMigrationsErr
	}
	out := make([]Migration, len(cachedMigrations))
	copy(out, cachedMigrations)
	return out, nil
}

// Apply 显式执行尚未应用的参与方 PostgreSQL 迁移；普通构造与启动期仅调用 VerifyApplied。
func Apply(ctx context.Context, db *sql.DB) ([]AppliedMigration, error) {
	if db == nil {
		return nil, ErrNilDB
	}
	if ctx == nil {
		ctx = context.Background()
	}
	all, err := Migrations()
	if err != nil {
		return nil, err
	}
	if err := ensureTable(ctx, db); err != nil {
		return nil, err
	}
	var newlyApplied []AppliedMigration
	for _, m := range all {
		applied, rec, err := applyOne(ctx, db, m)
		if err != nil {
			return newlyApplied, err
		}
		if applied {
			newlyApplied = append(newlyApplied, rec)
		}
	}
	return newlyApplied, nil
}

// Applied 只读查询已应用的参与方迁移记录。
func Applied(ctx context.Context, db *sql.DB) ([]AppliedMigration, error) {
	if db == nil {
		return nil, ErrNilDB
	}
	if ctx == nil {
		ctx = context.Background()
	}
	var exists bool
	if err := db.QueryRowContext(ctx, `SELECT to_regclass($1) IS NOT NULL`, SchemaMigrationsTable).Scan(&exists); err != nil {
		return nil, fmt.Errorf("transaction/migrations: check table: %w", err)
	}
	if !exists {
		return nil, ErrSchemaMigrationsTableMissing
	}
	rows, err := db.QueryContext(ctx, `SELECT version, name, checksum, applied_at FROM sys_tx_participant_schema_migrations ORDER BY version ASC`)
	if err != nil {
		return nil, fmt.Errorf("transaction/migrations: query applied: %w", err)
	}
	defer rows.Close()
	var out []AppliedMigration
	for rows.Next() {
		var rec AppliedMigration
		if err := rows.Scan(&rec.Version, &rec.Name, &rec.Checksum, &rec.AppliedAt); err != nil {
			return nil, err
		}
		out = append(out, rec)
	}
	return out, rows.Err()
}

// VerifyApplied 启动期只读核验全部参与方表迁移已应用且校验和一致。
func VerifyApplied(ctx context.Context, db *sql.DB) error {
	all, err := Migrations()
	if err != nil {
		return err
	}
	appliedList, err := Applied(ctx, db)
	if err != nil {
		return err
	}
	byVersion := make(map[int]AppliedMigration, len(appliedList))
	for _, item := range appliedList {
		byVersion[item.Version] = item
	}
	for _, expected := range all {
		got, ok := byVersion[expected.Version]
		if !ok {
			return fmt.Errorf("%w: version %d (%s)", ErrPendingMigration, expected.Version, expected.Name)
		}
		if got.Checksum != expected.Checksum {
			return fmt.Errorf("%w: version %d (%s)", ErrChecksumMismatch, expected.Version, expected.Name)
		}
	}
	return nil
}

func ensureTable(ctx context.Context, db *sql.DB) error {
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	if _, err := tx.ExecContext(ctx, `SELECT pg_advisory_xact_lock(hashtext($1 || current_schema()))`, migrationLockPrefix); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `
		CREATE TABLE IF NOT EXISTS sys_tx_participant_schema_migrations (
			version    INTEGER     PRIMARY KEY,
			name       TEXT        NOT NULL,
			checksum   TEXT        NOT NULL,
			applied_at TIMESTAMPTZ NOT NULL DEFAULT now()
		)`); err != nil {
		return err
	}
	return tx.Commit()
}

func applyOne(ctx context.Context, db *sql.DB, m Migration) (bool, AppliedMigration, error) {
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return false, AppliedMigration{}, err
	}
	defer func() { _ = tx.Rollback() }()
	if _, err := tx.ExecContext(ctx, `SELECT pg_advisory_xact_lock(hashtext($1 || current_schema()))`, migrationLockPrefix); err != nil {
		return false, AppliedMigration{}, err
	}
	var existing string
	err = tx.QueryRowContext(ctx, `SELECT checksum FROM sys_tx_participant_schema_migrations WHERE version = $1`, m.Version).Scan(&existing)
	if err == nil {
		if existing != m.Checksum {
			return false, AppliedMigration{}, fmt.Errorf("%w: version %d", ErrChecksumMismatch, m.Version)
		}
		return false, AppliedMigration{}, tx.Commit()
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return false, AppliedMigration{}, err
	}
	if _, err := tx.ExecContext(ctx, m.SQL); err != nil {
		return false, AppliedMigration{}, err
	}
	var appliedAt time.Time
	if err := tx.QueryRowContext(ctx, `INSERT INTO sys_tx_participant_schema_migrations (version, name, checksum) VALUES ($1, $2, $3) RETURNING applied_at`, m.Version, m.Name, m.Checksum).Scan(&appliedAt); err != nil {
		return false, AppliedMigration{}, err
	}
	if err := tx.Commit(); err != nil {
		return false, AppliedMigration{}, err
	}
	return true, AppliedMigration{
		Version:   m.Version,
		Name:      m.Name,
		Checksum:  m.Checksum,
		AppliedAt: appliedAt,
	}, nil
}

func loadEmbeddedMigrations() ([]Migration, error) {
	entries, err := fs.ReadDir(embeddedSQL, "sql")
	if err != nil {
		return nil, err
	}
	var list []Migration
	for _, e := range entries {
		if e.IsDir() || !strings.HasSuffix(e.Name(), ".sql") {
			continue
		}
		trimmed := strings.TrimSuffix(e.Name(), ".sql")
		idx := strings.IndexByte(trimmed, '_')
		if idx <= 0 || idx == len(trimmed)-1 {
			return nil, fmt.Errorf("transaction/migrations: invalid filename %q", e.Name())
		}
		v, err := strconv.Atoi(trimmed[:idx])
		if err != nil || v <= 0 {
			return nil, fmt.Errorf("transaction/migrations: invalid version in %q", e.Name())
		}
		raw, err := embeddedSQL.ReadFile("sql/" + e.Name())
		if err != nil {
			return nil, err
		}
		sum := sha256.Sum256(raw)
		list = append(list, Migration{
			Version:  v,
			Name:     trimmed[idx+1:],
			SQL:      strings.TrimSpace(string(raw)),
			Checksum: hex.EncodeToString(sum[:]),
		})
	}
	sort.Slice(list, func(i, j int) bool { return list[i].Version < list[j].Version })
	return list, nil
}
