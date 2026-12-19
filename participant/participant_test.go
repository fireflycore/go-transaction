package participant_test

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"io"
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
)

// --- In-memory transactional branch store & stub gormx DB for deterministic race/concurrency tests ---

type stubDBState struct {
	mu        sync.Mutex
	commitErr error
	commits   int
	rollbacks int
}

type stubConnector struct{ state *stubDBState }

func (c *stubConnector) Connect(context.Context) (driver.Conn, error) {
	return &stubConn{state: c.state}, nil
}
func (c *stubConnector) Driver() driver.Driver { return stubDriver{} }

type stubDriver struct{}

func (stubDriver) Open(string) (driver.Conn, error) { return nil, errors.New("unused") }

type stubConn struct{ state *stubDBState }

func (c *stubConn) Prepare(string) (driver.Stmt, error) { return nil, errors.New("unused") }
func (c *stubConn) Close() error                        { return nil }
func (c *stubConn) Begin() (driver.Tx, error)           { return &stubTx{state: c.state}, nil }
func (c *stubConn) BeginTx(context.Context, driver.TxOptions) (driver.Tx, error) {
	return &stubTx{state: c.state}, nil
}
func (c *stubConn) ExecContext(context.Context, string, []driver.NamedValue) (driver.Result, error) {
	return driver.RowsAffected(1), nil
}
func (c *stubConn) QueryContext(context.Context, string, []driver.NamedValue) (driver.Rows, error) {
	return &emptyRows{}, nil
}

type stubTx struct{ state *stubDBState }

func (t *stubTx) Commit() error {
	t.state.mu.Lock()
	defer t.state.mu.Unlock()
	if t.state.commitErr != nil {
		return t.state.commitErr
	}
	t.state.commits++
	return nil
}
func (t *stubTx) Rollback() error {
	t.state.mu.Lock()
	defer t.state.mu.Unlock()
	t.state.rollbacks++
	return nil
}

type emptyRows struct{}

func (emptyRows) Columns() []string         { return []string{"ok"} }
func (emptyRows) Close() error              { return nil }
func (emptyRows) Next([]driver.Value) error { return io.EOF }

func newStubTx(t *testing.T) (*tx.Manager, *stubDBState) {
	t.Helper()
	st := &stubDBState{}
	sqlDB := sql.OpenDB(&stubConnector{state: st})
	t.Cleanup(func() { _ = sqlDB.Close() })
	db, err := gorm.Open(postgres.New(postgres.Config{Conn: sqlDB}), &gorm.Config{
		DisableAutomaticPing: true,
		Logger:               gormlogger.Discard,
	})
	if err != nil {
		t.Fatal(err)
	}
	mgr, err := tx.NewManager(db)
	if err != nil {
		t.Fatal(err)
	}
	return mgr, st
}

// memBranchStore simulates row-level locking and transactional commit/rollback semantics for unit tests.
type memBranchStore struct {
	mu      sync.Mutex
	locks   map[participant.BranchKey]*sync.Mutex
	rows    map[participant.BranchKey]*participant.BranchRecord
	staging map[participant.BranchKey]*participant.BranchRecord
}

func newMemBranchStore() *memBranchStore {
	return &memBranchStore{
		locks:   make(map[participant.BranchKey]*sync.Mutex),
		rows:    make(map[participant.BranchKey]*participant.BranchRecord),
		staging: make(map[participant.BranchKey]*participant.BranchRecord),
	}
}

func (m *memBranchStore) keyLock(key participant.BranchKey) *sync.Mutex {
	m.mu.Lock()
	defer m.mu.Unlock()
	l, ok := m.locks[key]
	if !ok {
		l = &sync.Mutex{}
		m.locks[key] = l
	}
	return l
}

func cloneBranchRecord(r *participant.BranchRecord) *participant.BranchRecord {
	if r == nil {
		return nil
	}
	cp := *r
	cp.Forward.OutputBytes = append([]byte(nil), r.Forward.OutputBytes...)
	cp.Confirm.OutputBytes = append([]byte(nil), r.Confirm.OutputBytes...)
	cp.Reverse.OutputBytes = append([]byte(nil), r.Reverse.OutputBytes...)
	return &cp
}

func (m *memBranchStore) EnsureAndLockInTx(txCtx context.Context, provider tx.DBProvider, key participant.BranchKey, mode transaction.Mode, version string, now time.Time) (*participant.BranchRecord, error) {
	if _, err := provider.TxDB(txCtx); err != nil {
		return nil, err
	}
	kl := m.keyLock(key)
	kl.Lock()
	// 此内存替身只保护映射访问；数据库事务锁语义由真实 PostgreSQL 回归验证。
	m.mu.Lock()
	existing, ok := m.rows[key]
	if !ok {
		existing = &participant.BranchRecord{
			TransactionId:      key.TransactionId,
			ParticipantName:    key.ParticipantName,
			BranchId:           key.BranchId,
			ParticipantVersion: version,
			Mode:               mode,
			CreatedAt:          now,
			UpdatedAt:          now,
		}
	}
	cp := cloneBranchRecord(existing)
	m.mu.Unlock()
	kl.Unlock()
	return cp, nil
}

func (m *memBranchStore) SaveInTx(txCtx context.Context, provider tx.DBProvider, rec *participant.BranchRecord) error {
	if _, err := provider.TxDB(txCtx); err != nil {
		return err
	}
	// Commit visibility only after root tx commits!
	key := participant.BranchKey{
		TransactionId:   rec.TransactionId,
		ParticipantName: rec.ParticipantName,
		BranchId:        rec.BranchId,
	}
	snapshot := cloneBranchRecord(rec)
	if sp, ok := provider.(tx.SavePointManage); ok {
		return sp.RegisterAfterCommit(txCtx, func(context.Context) {
			m.mu.Lock()
			m.rows[key] = snapshot
			m.mu.Unlock()
		})
	}
	m.mu.Lock()
	m.rows[key] = snapshot
	m.mu.Unlock()
	return nil
}

func (m *memBranchStore) GetReadOnly(ctx context.Context, provider tx.DBProvider, key participant.BranchKey) (*participant.BranchRecord, bool, error) {
	if _, err := provider.DB(ctx); err != nil {
		return nil, false, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	rec, ok := m.rows[key]
	if !ok {
		return nil, false, nil
	}
	return cloneBranchRecord(rec), true, nil
}

func packVal(t *testing.T, s string) *transaction.PayloadEnvelope {
	t.Helper()
	env, err := transaction.PackPayload(s, stringCodec{}, "v1", transaction.DefaultMaxPayloadBytes)
	if err != nil {
		t.Fatal(err)
	}
	return env
}

func TestRegistrationValidationRejectsMissingPhasesAndDuplicates(t *testing.T) {
	mgr, _ := newStubTx(t)
	noop := func(context.Context, transaction.BranchContext, any) (transaction.BranchHandlerResult, error) {
		return transaction.BranchHandlerResult{}, nil
	}
	spec := transaction.PayloadSpec{
		Codec:         stringCodec{},
		SchemaVersion: "v1",
	}

	if _, err := transaction.RegisterTransactions(transaction.RegisterSagaParticipant(transaction.SagaParticipantSpec{
		Name:         "stock.deduct",
		Version:      "v1",
		TxManager:    mgr,
		ExecuteInput: spec,
		Execute:      noop,
	})); !errors.Is(err, transaction.ErrInvalidArgument) {
		t.Fatalf("missing Compensate must fail: %v", err)
	}

	if _, err := transaction.RegisterTransactions(transaction.RegisterTCCParticipant(transaction.TCCParticipantSpec{
		Name:      "wallet.freeze",
		Version:   "v1",
		TxManager: mgr,
		TryInput:  spec,
		Try:       noop,
		Confirm:   noop,
	})); !errors.Is(err, transaction.ErrInvalidArgument) {
		t.Fatalf("missing Cancel must fail: %v", err)
	}

	if _, err := transaction.RegisterTransactions(
		transaction.RegisterSagaParticipant(transaction.SagaParticipantSpec{
			Name:         "stock.deduct",
			Version:      "v1",
			TxManager:    mgr,
			ExecuteInput: spec,
			Execute:      noop,
			Compensate:   noop,
		}),
		transaction.RegisterSagaParticipant(transaction.SagaParticipantSpec{
			Name:         "stock.deduct",
			Version:      "v1",
			TxManager:    mgr,
			ExecuteInput: spec,
			Execute:      noop,
			Compensate:   noop,
		}),
	); !errors.Is(err, transaction.ErrInvalidArgument) {
		t.Fatalf("duplicate registration must fail: %v", err)
	}
}

func TestRegistryVersionsShareDatabaseAndLookupIsImmutable(t *testing.T) {
	manager, _ := newStubTx(t)
	otherDatabase, _ := newStubTx(t)
	root, err := manager.DB(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	samePool, err := tx.NewManager(root)
	if err != nil {
		t.Fatal(err)
	}
	noop := func(context.Context, transaction.BranchContext, any) (transaction.BranchHandlerResult, error) {
		return transaction.BranchHandlerResult{}, nil
	}
	declare := func(version string, manager tx.SavePointManage) transaction.Declaration {
		return transaction.RegisterSagaParticipant(transaction.SagaParticipantSpec{
			Name:         "stock.reserve",
			Version:      version,
			TxManager:    manager,
			ExecuteInput: transaction.PayloadSpec{Codec: stringCodec{}},
			Execute:      noop,
			Compensate:   noop,
		})
	}
	if _, err := transaction.RegisterTransactions(declare("v1", manager), declare("v2", otherDatabase)); !errors.Is(err, transaction.ErrInvalidArgument) {
		t.Fatalf("ambiguous multi-version query database accepted: %v", err)
	}
	registry, err := transaction.RegisterTransactions(declare("v1", manager), declare("v2", samePool))
	if err != nil {
		t.Fatal(err)
	}
	for range 20 {
		selected, found := registry.TransactionManagerFor("stock.reserve")
		if !found || selected != manager {
			t.Fatal("query manager is not the stable first registration")
		}
	}
	view, _, err := registry.Lookup("stock.reserve", "v1", transaction.ModeSaga, transaction.PhaseSagaExecute)
	if err != nil {
		t.Fatal(err)
	}
	delete(view.PhaseSpecs, transaction.PhaseSagaExecute)
	if _, _, err := registry.Lookup("stock.reserve", "v1", transaction.ModeSaga, transaction.PhaseSagaExecute); err != nil {
		t.Fatalf("external view mutated frozen registry: %v", err)
	}
}

func TestParticipantArbitrationMatrix(t *testing.T) {
	mgr, dbState := newStubTx(t)
	store := newMemBranchStore()
	spec := transaction.PayloadSpec{
		Codec:         stringCodec{},
		SchemaVersion: "v1",
	}

	var sagaExecCalls, sagaCompCalls atomic.Int32
	var tccTryCalls, tccConfirmCalls, tccCancelCalls atomic.Int32
	var childHookRan atomic.Bool

	reg, err := transaction.RegisterTransactions(
		transaction.RegisterSagaParticipant(transaction.SagaParticipantSpec{
			Name:         "stock.reserve",
			Version:      "v1",
			TxManager:    mgr,
			ExecuteInput: spec,
			Execute: func(txCtx context.Context, _ transaction.BranchContext, in any) (transaction.BranchHandlerResult, error) {
				v := in.(string)
				if v == "reject-me" {
					mgr.AfterCommit(txCtx, func(context.Context) { childHookRan.Store(true) })
					return transaction.BranchHandlerResult{}, transaction.NewRejection("OUT_OF_STOCK", "insufficient stock")
				}
				sagaExecCalls.Add(1)
				return transaction.BranchHandlerResult{
					Output: packVal(t, "reserved:"+v),
				}, nil
			},
			Compensate: func(txCtx context.Context, _ transaction.BranchContext, in any) (transaction.BranchHandlerResult, error) {
				sagaCompCalls.Add(1)
				return transaction.BranchHandlerResult{
					Output: packVal(t, "compensated"),
				}, nil
			},
		}),
		transaction.RegisterTCCParticipant(transaction.TCCParticipantSpec{
			Name:      "wallet.hold",
			Version:   "v1",
			TxManager: mgr,
			TryInput:  spec,
			Try: func(txCtx context.Context, _ transaction.BranchContext, in any) (transaction.BranchHandlerResult, error) {
				tccTryCalls.Add(1)
				return transaction.BranchHandlerResult{
					Output: packVal(t, "held"),
				}, nil
			},
			Confirm: func(txCtx context.Context, _ transaction.BranchContext, in any) (transaction.BranchHandlerResult, error) {
				tccConfirmCalls.Add(1)
				return transaction.BranchHandlerResult{
					Output: packVal(t, "confirmed"),
				}, nil
			},
			Cancel: func(txCtx context.Context, _ transaction.BranchContext, in any) (transaction.BranchHandlerResult, error) {
				tccCancelCalls.Add(1)
				return transaction.BranchHandlerResult{
					Output: packVal(t, "cancelled"),
				}, nil
			},
		}),
	)
	if err != nil {
		t.Fatal(err)
	}

	srv, err := participant.NewExecutor(reg, participant.WithStore(store))
	if err != nil {
		t.Fatal(err)
	}
	executor := srv
	ctx := context.Background()

	// 1. Unregistered payload type rejected before invoking business handler.
	wrongPayload := packVal(t, "wrong type")
	wrongPayload.TypeId = "test/unregistered"
	_, err = executor.ExecuteBranch(ctx, &transaction.ExecuteBranchRequest{
		TransactionId:      "tx-bad",
		BranchId:           "b1",
		Mode:               transaction.ModeSaga,
		FlowName:           "f",
		FlowVersion:        "v1",
		ParticipantName:    "stock.reserve",
		ParticipantVersion: "v1",
		Phase:              transaction.PhaseSagaExecute,
		AttemptNo:          1,
		Input:              wrongPayload,
	})
	if !errors.Is(err, transaction.ErrUnregisteredPayloadType) {
		t.Fatalf("expected ErrUnregisteredPayloadType, got %v", err)
	}

	// 2. Saga Execute + duplicate replay (response lost) + digest conflict + Compensate + GetBranch.
	execReq := &transaction.ExecuteBranchRequest{
		TransactionId:      "tx-saga-1",
		BranchId:           "b1",
		Mode:               transaction.ModeSaga,
		FlowName:           "order",
		FlowVersion:        "v1",
		ParticipantName:    "stock.reserve",
		ParticipantVersion: "v1",
		Phase:              transaction.PhaseSagaExecute,
		AttemptNo:          1,
		Input:              packVal(t, "sku-1"),
	}
	r1, err := executor.ExecuteBranch(ctx, execReq)
	if err != nil || r1.Replayed || r1.Result.Outcome != transaction.OutcomeSucceeded {
		t.Fatalf("first execute failed: resp=%v err=%v", r1, err)
	}
	r2, err := executor.ExecuteBranch(ctx, execReq)
	if err != nil || !r2.Replayed || sagaExecCalls.Load() != 1 {
		t.Fatalf("duplicate execute must replay without running business twice: resp=%v calls=%d err=%v", r2, sagaExecCalls.Load(), err)
	}
	// Different input digest on same phase -> conflict.
	badExec := *execReq
	badExec.Input = packVal(t, "sku-DIFFERENT")
	if _, err := executor.ExecuteBranch(ctx, &badExec); !errors.Is(err, transaction.ErrPayloadDigestMismatch) {
		t.Fatalf("expected ErrPayloadDigestMismatch, got %v", err)
	}

	// 3. Empty compensate arrives BEFORE Execute -> blocks late Execute!
	emptyComp, err := executor.ExecuteBranch(ctx, &transaction.ExecuteBranchRequest{
		TransactionId:      "tx-empty-1",
		BranchId:           "b1",
		Mode:               transaction.ModeSaga,
		FlowName:           "order",
		FlowVersion:        "v1",
		ParticipantName:    "stock.reserve",
		ParticipantVersion: "v1",
		Phase:              transaction.PhaseSagaCompensate,
		AttemptNo:          1,
		Input:              packVal(t, "sku-2"),
	})
	if err != nil || emptyComp.Result.Outcome != transaction.OutcomeEmptyCleanup || sagaCompCalls.Load() != 0 {
		t.Fatalf("expected EMPTY_CLEANUP without invoking business compensate: resp=%v calls=%d err=%v", emptyComp, sagaCompCalls.Load(), err)
	}
	_, err = executor.ExecuteBranch(ctx, &transaction.ExecuteBranchRequest{
		TransactionId:      "tx-empty-1",
		BranchId:           "b1",
		Mode:               transaction.ModeSaga,
		FlowName:           "order",
		FlowVersion:        "v1",
		ParticipantName:    "stock.reserve",
		ParticipantVersion: "v1",
		Phase:              transaction.PhaseSagaExecute,
		AttemptNo:          1,
		Input:              packVal(t, "sku-2"),
	})
	if !errors.Is(err, transaction.ErrEmptyCleanupBlocked) {
		t.Fatalf("late forward after empty cleanup must be blocked: %v", err)
	}

	// 4. Deterministic business rejection rolls back child hook via savepoint and persists REJECTED.
	rejResp, err := executor.ExecuteBranch(ctx, &transaction.ExecuteBranchRequest{
		TransactionId:      "tx-rej-1",
		BranchId:           "b1",
		Mode:               transaction.ModeSaga,
		FlowName:           "order",
		FlowVersion:        "v1",
		ParticipantName:    "stock.reserve",
		ParticipantVersion: "v1",
		Phase:              transaction.PhaseSagaExecute,
		AttemptNo:          1,
		Input:              packVal(t, "reject-me"),
	})
	if err != nil || rejResp.Result.Outcome != transaction.OutcomeRejected || rejResp.Result.RejectionCode != "OUT_OF_STOCK" {
		t.Fatalf("expected structured REJECTED outcome: resp=%v err=%v", rejResp, err)
	}
	if childHookRan.Load() {
		t.Fatal("child AfterCommit hook registered before business rejection must be rolled back by savepoint")
	}

	// 5. TCC Try -> Confirm -> Cancel rejected (mutual exclusion).
	tccBase := func(phase transaction.Phase) *transaction.ExecuteBranchRequest {
		return &transaction.ExecuteBranchRequest{
			TransactionId:      "tx-tcc-1",
			BranchId:           "b1",
			Mode:               transaction.ModeTCC,
			FlowName:           "pay",
			FlowVersion:        "v1",
			ParticipantName:    "wallet.hold",
			ParticipantVersion: "v1",
			Phase:              phase,
			AttemptNo:          1,
			Input:              packVal(t, "amt-100"),
		}
	}
	if _, err := executor.ExecuteBranch(ctx, tccBase(transaction.PhaseTCCTry)); err != nil {
		t.Fatalf("TCC Try failed: %v", err)
	}
	if _, err := executor.ExecuteBranch(ctx, tccBase(transaction.PhaseTCCConfirm)); err != nil {
		t.Fatalf("TCC Confirm failed: %v", err)
	}
	if _, err := executor.ExecuteBranch(ctx, tccBase(transaction.PhaseTCCCancel)); !errors.Is(err, transaction.ErrPhaseConflict) {
		t.Fatalf("TCC Cancel after Confirm must fail with ErrPhaseConflict, got %v", err)
	}
	if tccTryCalls.Load() != 1 || tccConfirmCalls.Load() != 1 || tccCancelCalls.Load() != 0 {
		t.Fatalf("unexpected TCC call counts: try=%d confirm=%d cancel=%d", tccTryCalls.Load(), tccConfirmCalls.Load(), tccCancelCalls.Load())
	}

	// 6. GetBranch read-only verification.
	gb, err := executor.GetBranch(ctx, &transaction.GetBranchRequest{
		TransactionId:   "tx-tcc-1",
		ParticipantName: "wallet.hold",
		BranchId:        "b1",
		Phase:           transaction.PhaseTCCConfirm,
	})
	if err != nil || !gb.Found || gb.RequestedPhaseResult.Outcome != transaction.OutcomeSucceeded {
		t.Fatalf("unexpected GetBranch result: %v err=%v", gb, err)
	}
	gbMissing, err := executor.GetBranch(ctx, &transaction.GetBranchRequest{
		TransactionId:   "tx-nonexistent",
		ParticipantName: "wallet.hold",
		BranchId:        "b9",
	})
	if err != nil || gbMissing.Found {
		t.Fatalf("GetBranch must never fabricate success for missing branch: %v err=%v", gbMissing, err)
	}

	// 7. An external active gormx transaction is rejected by the executor.
	err = mgr.InTx(ctx, func(outerTxCtx context.Context) error {
		_, callErr := srv.ExecuteBranch(outerTxCtx, execReq)
		if !errors.Is(callErr, transaction.ErrExternalTxActive) {
			t.Fatalf("expected ErrExternalTxActive, got %v", callErr)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}

	// 8. Commit uncertain does not falsely report success or cache terminal result.
	dbState.mu.Lock()
	dbState.commitErr = errors.New("connection lost at commit")
	dbState.mu.Unlock()
	_, err = executor.ExecuteBranch(ctx, &transaction.ExecuteBranchRequest{
		TransactionId:      "tx-uncertain-1",
		BranchId:           "b1",
		Mode:               transaction.ModeSaga,
		FlowName:           "order",
		FlowVersion:        "v1",
		ParticipantName:    "stock.reserve",
		ParticipantVersion: "v1",
		Phase:              transaction.PhaseSagaExecute,
		AttemptNo:          1,
		Input:              packVal(t, "sku-u"),
	})
	dbState.mu.Lock()
	dbState.commitErr = nil
	dbState.mu.Unlock()
	if !errors.Is(err, transaction.ErrCommitUncertain) {
		t.Fatalf("expected ErrCommitUncertain, got %v", err)
	}
	gbU, err := executor.GetBranch(ctx, &transaction.GetBranchRequest{
		TransactionId:   "tx-uncertain-1",
		ParticipantName: "stock.reserve",
		BranchId:        "b1",
	})
	if err != nil || gbU.Found {
		t.Fatalf("uncommitted branch must not appear committed: %v err=%v", gbU, err)
	}
}

// stringCodec is an application-owned codec fixture with no protocol dependency.
type stringCodec struct{}

func (stringCodec) TypeId() string                   { return "test/string" }
func (stringCodec) Encode(value any) ([]byte, error) { return json.Marshal(value.(string)) }
func (stringCodec) Decode(data []byte) (any, error) {
	var value string
	if err := json.Unmarshal(data, &value); err != nil {
		return nil, err
	}
	return value, nil
}
