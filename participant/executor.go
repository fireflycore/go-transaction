package participant

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	transaction "github.com/fireflycore/go-transaction"
	"github.com/fireflycore/gormx/tx"
)

// Executor 在独立 gormx 根事务中执行已注册参与方，不处理网络协议。
type Executor struct {
	// registry 为冻结后的不可变参与方注册表。
	registry *transaction.Registry
	// store 为本地分支阶段仲裁持久化存储（默认 PostgreSQL PGStore）。
	store BranchStore
	// now 为统一 UTC 时钟函数（便于确定性测试）。
	now func() time.Time
}

// Option 配置参与方 Executor 的可选参数。
type Option func(*Executor)

// WithStore 注入自定义参与方仲裁存储（默认使用 PostgreSQL PGStore）。
func WithStore(store BranchStore) Option {
	return func(s *Executor) {
		if store != nil {
			s.store = store
		}
	}
}

// WithClock 注入自定义时钟，便于确定性测试。
func WithClock(now func() time.Time) Option {
	return func(s *Executor) {
		if now != nil {
			s.now = now
		}
	}
}

// NewExecutor 使用冻结后的 *transaction.Registry 构造本地参与方执行器。
func NewExecutor(registry *transaction.Registry, opts ...Option) (*Executor, error) {
	if registry == nil {
		return nil, fmt.Errorf("%w: nil transaction registry", transaction.ErrInvalidArgument)
	}
	s := &Executor{
		registry: registry,
		store:    NewPGStore(),
		now:      func() time.Time { return time.Now().UTC() },
	}
	for _, opt := range opts {
		if opt != nil {
			opt(s)
		}
	}
	return s, nil
}

// ExecuteBranch 在独立 gormx 根事务中执行参与方阶段仲裁、输入校验与本地业务端口调用。
func (s *Executor) ExecuteBranch(ctx context.Context, req *transaction.ExecuteBranchRequest) (*transaction.ExecuteBranchResponse, error) {
	if req == nil {
		return nil, transaction.ErrInvalidArgument
	}
	txId := strings.TrimSpace(req.TransactionId)
	branchId := strings.TrimSpace(req.BranchId)
	partName := strings.TrimSpace(req.ParticipantName)
	partVer := strings.TrimSpace(req.ParticipantVersion)
	mode := req.Mode
	phase := req.Phase

	if txId == "" || branchId == "" || partName == "" || partVer == "" ||
		(mode != transaction.ModeSaga && mode != transaction.ModeTCC) || phase == "" || req.AttemptNo == 0 {
		return nil, fmt.Errorf("%w: missing or invalid ExecuteBranch identity fields", transaction.ErrInvalidArgument)
	}

	regPart, regPhase, err := s.registry.Lookup(partName, partVer, mode, phase)
	if err != nil {
		return nil, err
	}

	decodedInput, inputDigest, err := transaction.UnpackPayload(
		req.Input,
		regPhase.Input.Codec,
		regPhase.Input.SchemaVersion,
		regPhase.Input.MaxBytes,
	)
	if err != nil {
		return nil, err
	}

	bctx := transaction.BranchContext{
		TransactionId:      txId,
		BranchId:           branchId,
		Mode:               mode,
		FlowName:           req.FlowName,
		FlowVersion:        req.FlowVersion,
		ParticipantName:    partName,
		ParticipantVersion: partVer,
		Phase:              phase,
		AttemptNo:          req.AttemptNo,
		CorrelationId:      req.CorrelationId,
		TraceParent:        req.TraceParent,
	}
	key := BranchKey{
		TransactionId:   txId,
		ParticipantName: partName,
		BranchId:        branchId,
	}

	var response *transaction.ExecuteBranchResponse
	txErr := regPart.TxManager.InRootTx(ctx, func(rootCtx context.Context) error {
		now := s.now().UTC()
		rec, err := s.store.EnsureAndLockInTx(rootCtx, regPart.TxManager, key, mode, partVer, now)
		if err != nil {
			return err
		}
		if rec.Mode != mode || rec.ParticipantVersion != partVer {
			return fmt.Errorf("%w: branch registered as %s@%s, incoming %s@%s",
				transaction.ErrPhaseConflict, rec.Mode, rec.ParticipantVersion, mode, partVer)
		}

		// 1. 仲裁检查：同阶段幂等重放、空清理阻断、阶段互斥。
		replayed, emptyCleanup, arbErr := arbitratePhase(rec, phase, inputDigest)
		if arbErr != nil {
			return arbErr
		}
		if replayed != nil {
			response = &transaction.ExecuteBranchResponse{
				Result:   replayed.Result(txId, branchId, partName, partVer, phase),
				Replayed: true,
			}
			return nil
		}
		if emptyCleanup {
			ts := now
			rec.EmptyCleanupRecorded = true
			rec.Reverse = PhaseRecord{
				Status:      transaction.OutcomeEmptyCleanup,
				InputDigest: inputDigest,
				CommittedAt: &ts,
			}
			rec.UpdatedAt = now
			if err := s.store.SaveInTx(rootCtx, regPart.TxManager, rec); err != nil {
				return err
			}
			response = &transaction.ExecuteBranchResponse{
				Result:   rec.Reverse.Result(txId, branchId, partName, partVer, phase),
				Replayed: false,
			}
			return nil
		}

		// 2. 在受控保存点内执行本地业务端口：
		//    确定性业务拒绝将回滚子业务及子钩子，在父根事务落盘 REJECTED 后提交。
		var handlerRes transaction.BranchHandlerResult
		savePointErr := regPart.TxManager.InSavePoint(rootCtx, func(scopeCtx context.Context) error {
			var innerErr error
			handlerRes, innerErr = regPhase.Handler(scopeCtx, bctx, decodedInput)
			return innerErr
		})

		if rej, isRejection := transaction.AsRejection(savePointErr); isRejection {
			ts := now
			pr := PhaseRecord{
				Status:           transaction.OutcomeRejected,
				InputDigest:      inputDigest,
				RejectionCode:    rej.Code,
				RejectionMessage: rej.Message,
				CommittedAt:      &ts,
			}
			setPhaseRecord(rec, phase, pr)
			rec.UpdatedAt = now
			if err := s.store.SaveInTx(rootCtx, regPart.TxManager, rec); err != nil {
				return err
			}
			response = &transaction.ExecuteBranchResponse{
				Result:   pr.Result(txId, branchId, partName, partVer, phase),
				Replayed: false,
			}
			return nil
		}
		if savePointErr != nil {
			// 临时故障回滚整个根事务，绝不缓存虚假终态。
			if transaction.IsRetryableOrUncertain(savePointErr) {
				return savePointErr
			}
			return fmt.Errorf("%w: %v", transaction.ErrRetryableFailure, savePointErr)
		}

		// 3. 业务成功：校验可选输出载荷，并在同一根事务落盘阶段成功记录。
		ts := now
		pr := PhaseRecord{
			Status:      transaction.OutcomeSucceeded,
			InputDigest: inputDigest,
			CommittedAt: &ts,
		}
		if handlerRes.Output != nil {
			outEnv := handlerRes.Output
			if _, err := transaction.ValidatePayloadEnvelope(outEnv, "", "", transaction.DefaultMaxPayloadBytes); err != nil {
				return err
			}
			pr.OutputTypeId = outEnv.TypeId
			pr.OutputSchemaVersion = outEnv.SchemaVersion
			pr.OutputBytes = append([]byte(nil), outEnv.Value...)
		}
		setPhaseRecord(rec, phase, pr)
		rec.UpdatedAt = now
		if err := s.store.SaveInTx(rootCtx, regPart.TxManager, rec); err != nil {
			return err
		}
		response = &transaction.ExecuteBranchResponse{
			Result:   pr.Result(txId, branchId, partName, partVer, phase),
			Replayed: false,
		}
		return nil
	})
	if txErr != nil {
		switch {
		case errors.Is(txErr, tx.ErrExternalTxActive):
			return nil, transaction.ErrExternalTxActive
		case tx.IsCommitUncertain(txErr):
			return nil, fmt.Errorf("%w: %v", transaction.ErrCommitUncertain, txErr)
		default:
			return nil, txErr
		}
	}
	return response, nil
}

// GetBranch 只读查询参与方本地已提交阶段与结果，供超时或响应丢失后查证，绝不补造成功。
func (s *Executor) GetBranch(ctx context.Context, req *transaction.GetBranchRequest) (*transaction.GetBranchResponse, error) {
	if req == nil || strings.TrimSpace(req.TransactionId) == "" ||
		strings.TrimSpace(req.ParticipantName) == "" ||
		strings.TrimSpace(req.BranchId) == "" {
		return nil, transaction.ErrInvalidArgument
	}
	txMgr, ok := s.registry.TransactionManagerFor(req.ParticipantName)
	if !ok {
		return nil, fmt.Errorf("%w: participant %q", transaction.ErrUnregisteredHandler, req.ParticipantName)
	}
	rec, found, err := s.store.GetReadOnly(ctx, txMgr, BranchKey{
		TransactionId:   req.TransactionId,
		ParticipantName: req.ParticipantName,
		BranchId:        req.BranchId,
	})
	if err != nil {
		return nil, err
	}
	if !found {
		return &transaction.GetBranchResponse{Found: false}, nil
	}

	fwdPhase := transaction.PhaseSagaExecute
	revPhase := transaction.PhaseSagaCompensate
	if rec.Mode == transaction.ModeTCC {
		fwdPhase = transaction.PhaseTCCTry
		revPhase = transaction.PhaseTCCCancel
	}

	resp := &transaction.GetBranchResponse{
		Found:                true,
		Mode:                 rec.Mode,
		ParticipantVersion:   rec.ParticipantVersion,
		EmptyCleanupRecorded: rec.EmptyCleanupRecorded,
		ForwardResult:        rec.Forward.Result(rec.TransactionId, rec.BranchId, rec.ParticipantName, rec.ParticipantVersion, fwdPhase),
		ConfirmResult:        rec.Confirm.Result(rec.TransactionId, rec.BranchId, rec.ParticipantName, rec.ParticipantVersion, transaction.PhaseTCCConfirm),
		ReverseResult:        rec.Reverse.Result(rec.TransactionId, rec.BranchId, rec.ParticipantName, rec.ParticipantVersion, revPhase),
	}
	switch req.Phase {
	case transaction.PhaseSagaExecute, transaction.PhaseTCCTry:
		resp.RequestedPhaseResult = resp.ForwardResult
	case transaction.PhaseTCCConfirm:
		resp.RequestedPhaseResult = resp.ConfirmResult
	case transaction.PhaseSagaCompensate, transaction.PhaseTCCCancel:
		resp.RequestedPhaseResult = resp.ReverseResult
	}
	return resp, nil
}

// arbitratePhase 实现 T3 本地阶段仲裁表：
// - 同阶段重入：相同摘要返回已提交结果，不同摘要报 ErrPayloadDigestMismatch；
// - 逆向先于正向到达：返回 emptyCleanup=true 落盘空清理并阻止后续迟到正向；
// - 正向迟到于空清理之后：返回 ErrEmptyCleanupBlocked；
// - TCC Confirm 与 Cancel 互斥：已 Confirm 后 Cancel 或已 Cancel 后 Confirm 均报 ErrPhaseConflict；
// - TCC Confirm 必须先有已成功的 Try。
func arbitratePhase(rec *BranchRecord, phase transaction.Phase, inputDigest string) (replayed *PhaseRecord, emptyCleanup bool, err error) {
	switch phase {
	case transaction.PhaseSagaExecute, transaction.PhaseTCCTry:
		if rec.EmptyCleanupRecorded || rec.Reverse.Status == transaction.OutcomeEmptyCleanup {
			return nil, false, fmt.Errorf("%w: empty cleanup already recorded for branch %s", transaction.ErrEmptyCleanupBlocked, rec.BranchId)
		}
		if rec.Forward.Status != "" {
			if rec.Forward.InputDigest != inputDigest {
				return nil, false, fmt.Errorf("%w: forward phase repeated with different input", transaction.ErrPayloadDigestMismatch)
			}
			cp := rec.Forward
			return &cp, false, nil
		}
		if rec.Reverse.Status != "" || rec.Confirm.Status != "" {
			return nil, false, fmt.Errorf("%w: cannot execute forward after phase already advanced", transaction.ErrPhaseConflict)
		}
		return nil, false, nil

	case transaction.PhaseTCCConfirm:
		if rec.Confirm.Status != "" {
			if rec.Confirm.InputDigest != inputDigest {
				return nil, false, fmt.Errorf("%w: confirm phase repeated with different input", transaction.ErrPayloadDigestMismatch)
			}
			cp := rec.Confirm
			return &cp, false, nil
		}
		if rec.EmptyCleanupRecorded || rec.Reverse.Status != "" {
			return nil, false, fmt.Errorf("%w: cannot confirm branch %s after cancel/empty-cancel", transaction.ErrPhaseConflict, rec.BranchId)
		}
		if rec.Forward.Status != transaction.OutcomeSucceeded {
			return nil, false, fmt.Errorf("%w: cannot confirm branch %s without committed try success (forward=%q)", transaction.ErrPhaseConflict, rec.BranchId, rec.Forward.Status)
		}
		return nil, false, nil

	case transaction.PhaseSagaCompensate, transaction.PhaseTCCCancel:
		if rec.Reverse.Status != "" {
			if rec.Reverse.InputDigest != inputDigest {
				return nil, false, fmt.Errorf("%w: reverse phase repeated with different input", transaction.ErrPayloadDigestMismatch)
			}
			cp := rec.Reverse
			return &cp, false, nil
		}
		if rec.Confirm.Status != "" {
			return nil, false, fmt.Errorf("%w: cannot cancel/compensate branch %s after confirm", transaction.ErrPhaseConflict, rec.BranchId)
		}
		// 正向尚未提交或正向已确定拒绝（无正向效果）：执行空清理并永久阻止迟到正向。
		if rec.Forward.Status == "" || rec.Forward.Status == transaction.OutcomeRejected {
			return nil, true, nil
		}
		return nil, false, nil

	default:
		return nil, false, fmt.Errorf("%w: unsupported phase %q", transaction.ErrInvalidArgument, phase)
	}
}

func setPhaseRecord(rec *BranchRecord, phase transaction.Phase, pr PhaseRecord) {
	switch phase {
	case transaction.PhaseSagaExecute, transaction.PhaseTCCTry:
		rec.Forward = pr
	case transaction.PhaseTCCConfirm:
		rec.Confirm = pr
	case transaction.PhaseSagaCompensate, transaction.PhaseTCCCancel:
		rec.Reverse = pr
	}
}
