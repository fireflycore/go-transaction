//go:build integration

package participant_test

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	transaction "github.com/fireflycore/go-transaction"
	"github.com/fireflycore/go-transaction/participant"
	"github.com/fireflycore/gormx/tx"
	"gorm.io/driver/postgres"
	"gorm.io/gorm"
	gormlogger "gorm.io/gorm/logger"

	"github.com/fireflycore/go-transaction/entity"
)

func openIntegrationPG(t *testing.T) (*gorm.DB, *sql.DB) {
	t.Helper()
	dsn := loadPostgresTestDSN(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	adminDB, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Fatalf("open pg: %v", err)
	}
	t.Cleanup(func() { _ = adminDB.Close() })

	schema := fmt.Sprintf("it_tx_part_%d", time.Now().UnixNano())
	if _, err := adminDB.ExecContext(ctx, "CREATE SCHEMA "+schema); err != nil {
		t.Fatalf("create schema %s: %v", schema, err)
	}
	t.Cleanup(func() {
		c, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		_, _ = adminDB.ExecContext(c, "DROP SCHEMA IF EXISTS "+schema+" CASCADE")
	})

	sep := "&"
	if !strings.Contains(dsn, "?") {
		sep = "?"
	}
	schemaDB, err := sql.Open("pgx", dsn+sep+"search_path="+schema)
	if err != nil {
		t.Fatalf("open schema pg: %v", err)
	}
	t.Cleanup(func() { _ = schemaDB.Close() })

	if _, err := schemaDB.ExecContext(ctx, `CREATE TABLE it_part_ledger (id TEXT PRIMARY KEY, amount INT NOT NULL)`); err != nil {
		t.Fatalf("create ledger table: %v", err)
	}
	gdb, err := gorm.Open(postgres.New(postgres.Config{Conn: schemaDB}), &gorm.Config{Logger: gormlogger.Discard})
	if err != nil {
		t.Fatalf("gorm.Open: %v", err)
	}
	if err := gdb.WithContext(ctx).AutoMigrate(entity.Models()...); err != nil {
		t.Fatalf("initialize participant entities: %v", err)
	}
	return gdb, schemaDB
}

func TestParticipantEntitySchemaPostgres(t *testing.T) {
	db, sqlDB := openIntegrationPG(t)
	ctx := context.Background()
	if db.Migrator().HasTable("sys_tx_participant_schema_migrations") {
		t.Fatal("entity initialization must not create a migration version table")
	}
	if _, err := sqlDB.ExecContext(ctx, `INSERT INTO sys_tx_participant_branch
		(transaction_id, participant_name, branch_id, participant_version, mode)
		VALUES ('entity-test', 'stock.reserve', 'b1', 'v1', 'TCC')`); err != nil {
		t.Fatal(err)
	}
	if err := db.AutoMigrate(entity.Models()...); err != nil {
		t.Fatal(err)
	}
	var count int64
	if err := db.Model(&entity.Branch{}).Where("transaction_id = ?", "entity-test").Count(&count).Error; err != nil || count != 1 {
		t.Fatalf("reinitialization lost participant row: count=%d err=%v", count, err)
	}
	for name, statement := range map[string]string{
		"composite primary key": `INSERT INTO sys_tx_participant_branch
			(transaction_id, participant_name, branch_id, participant_version, mode)
			VALUES ('entity-test', 'stock.reserve', 'b1', 'v1', 'TCC')`,
		"required identity":            `UPDATE sys_tx_participant_branch SET transaction_id = ''`,
		"transaction mode":             `UPDATE sys_tx_participant_branch SET mode = 'UNKNOWN'`,
		"phase result":                 `UPDATE sys_tx_participant_branch SET forward_status = 'UNKNOWN'`,
		"confirm cancel exclusion":     `UPDATE sys_tx_participant_branch SET confirm_status = 'SUCCEEDED', reverse_status = 'SUCCEEDED'`,
		"empty cleanup blocks forward": `UPDATE sys_tx_participant_branch SET empty_cleanup_recorded = TRUE, forward_status = 'SUCCEEDED'`,
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := sqlDB.ExecContext(ctx, statement); err == nil {
				t.Fatal("entity constraints accepted invalid participant data")
			}
		})
	}

}

func TestRemotePostgreSQLParticipantArbitrationAndConcurrency(t *testing.T) {
	gdb, sqlDB := openIntegrationPG(t)
	mgr, err := tx.NewManager(gdb)
	if err != nil {
		t.Fatal(err)
	}

	var execCount, compCount atomic.Int32
	spec := transaction.PayloadSpec{
		Codec:         stringCodec{},
		SchemaVersion: "v1",
	}
	reg, err := transaction.RegisterTransactions(transaction.RegisterSagaParticipant(transaction.SagaParticipantSpec{
		Name:         "ledger.debit",
		Version:      "v1",
		TxManager:    mgr,
		ExecuteInput: spec,
		Execute: func(txCtx context.Context, bctx transaction.BranchContext, in any) (transaction.BranchHandlerResult, error) {
			v := in.(string)
			txDB, err := mgr.TxDB(txCtx)
			if err != nil {
				return transaction.BranchHandlerResult{}, err
			}
			if err := txDB.Exec(`INSERT INTO it_part_ledger(id, amount) VALUES (?, 100)`, bctx.TransactionId+":"+bctx.BranchId).Error; err != nil {
				return transaction.BranchHandlerResult{}, err
			}
			if v == "reject" {
				return transaction.BranchHandlerResult{}, transaction.NewRejection("REJECTED", "business rejected")
			}
			execCount.Add(1)
			return transaction.BranchHandlerResult{}, nil
		},
		Compensate: func(txCtx context.Context, bctx transaction.BranchContext, _ any) (transaction.BranchHandlerResult, error) {
			txDB, err := mgr.TxDB(txCtx)
			if err != nil {
				return transaction.BranchHandlerResult{}, err
			}
			if err := txDB.Exec(`DELETE FROM it_part_ledger WHERE id = ?`, bctx.TransactionId+":"+bctx.BranchId).Error; err != nil {
				return transaction.BranchHandlerResult{}, err
			}
			compCount.Add(1)
			return transaction.BranchHandlerResult{}, nil
		},
	}))
	if err != nil {
		t.Fatal(err)
	}

	srv, err := participant.NewExecutor(reg)
	if err != nil {
		t.Fatal(err)
	}
	executor := srv
	ctx := context.Background()

	// 1. Savepoint rejection rolls back ledger insert while persisting REJECTED in sys_tx_participant_branch.
	rejResp, err := executor.ExecuteBranch(ctx, &transaction.ExecuteBranchRequest{
		TransactionId:      "pg-tx-rej",
		BranchId:           "b1",
		Mode:               transaction.ModeSaga,
		FlowName:           "f",
		FlowVersion:        "v1",
		ParticipantName:    "ledger.debit",
		ParticipantVersion: "v1",
		Phase:              transaction.PhaseSagaExecute,
		AttemptNo:          1,
		Input:              packVal(t, "reject"),
	})
	if err != nil || rejResp.Result.Outcome != transaction.OutcomeRejected {
		t.Fatalf("expected REJECTED: resp=%v err=%v", rejResp, err)
	}
	var ledgerCount int
	if err := sqlDB.QueryRowContext(ctx, `SELECT COUNT(*) FROM it_part_ledger WHERE id = 'pg-tx-rej:b1'`).Scan(&ledgerCount); err != nil || ledgerCount != 0 {
		t.Fatalf("savepoint rejection must roll back business row: count=%d err=%v", ledgerCount, err)
	}

	// 2. Concurrent Execute and Compensate on same branch serialized cleanly by PostgreSQL row lock.
	var wg sync.WaitGroup
	start := make(chan struct{})
	var execErr, compErr error
	var compResp *transaction.ExecuteBranchResponse
	wg.Add(2)
	go func() {
		defer wg.Done()
		<-start
		_, execErr = executor.ExecuteBranch(ctx, &transaction.ExecuteBranchRequest{
			TransactionId:      "pg-tx-race",
			BranchId:           "b1",
			Mode:               transaction.ModeSaga,
			FlowName:           "f",
			FlowVersion:        "v1",
			ParticipantName:    "ledger.debit",
			ParticipantVersion: "v1",
			Phase:              transaction.PhaseSagaExecute,
			AttemptNo:          1,
			Input:              packVal(t, "ok"),
		})
	}()
	go func() {
		defer wg.Done()
		<-start
		compResp, compErr = executor.ExecuteBranch(ctx, &transaction.ExecuteBranchRequest{
			TransactionId:      "pg-tx-race",
			BranchId:           "b1",
			Mode:               transaction.ModeSaga,
			FlowName:           "f",
			FlowVersion:        "v1",
			ParticipantName:    "ledger.debit",
			ParticipantVersion: "v1",
			Phase:              transaction.PhaseSagaCompensate,
			AttemptNo:          1,
			Input:              packVal(t, "ok"),
		})
	}()
	close(start)
	wg.Wait()

	if compErr != nil {
		t.Fatalf("compensate failed: %v", compErr)
	}
	if compResp.Result.Outcome == transaction.OutcomeEmptyCleanup {
		if !errors.Is(execErr, transaction.ErrEmptyCleanupBlocked) {
			t.Fatalf("if empty cleanup won race, late execute must be blocked: %v", execErr)
		}
	} else if execErr != nil {
		t.Fatalf("if execute won race, both execute and compensate must succeed: execErr=%v", execErr)
	}
	// Either way, final ledger row count for pg-tx-race:b1 must be 0!
	if err := sqlDB.QueryRowContext(ctx, `SELECT COUNT(*) FROM it_part_ledger WHERE id = 'pg-tx-race:b1'`).Scan(&ledgerCount); err != nil || ledgerCount != 0 {
		t.Fatalf("expected 0 remaining ledger rows after race: count=%d err=%v", ledgerCount, err)
	}
}
