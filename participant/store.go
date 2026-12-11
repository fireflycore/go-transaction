package participant

import (
	"context"
	"errors"
	"fmt"
	"time"

	transaction "github.com/fireflycore/go-transaction"
	"github.com/fireflycore/gormx/tx"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"

	"github.com/fireflycore/go-transaction/entity"
)

// TableName 为参与方本地阶段仲裁表名。
const TableName = "sys_tx_participant_branch"

// PhaseRecord 保存单个分支阶段的已提交结果快照。
type PhaseRecord struct {
	// Status 为该阶段已提交的结构化结果分类。
	Status transaction.OutcomeStatus
	// InputDigest 为本阶段入参的规范 SHA-256 摘要。
	InputDigest string
	// RejectionCode 为确定性业务拒绝码。
	RejectionCode string
	// RejectionMessage 为确定性业务拒绝可读说明。
	RejectionMessage string
	// OutputTypeId 为成功输出载荷的稳定类型标识。
	OutputTypeId string
	// OutputSchemaVersion 为成功输出载荷版本号。
	OutputSchemaVersion string
	// OutputBytes 为成功输出的已编码字节。
	OutputBytes []byte
	// CommittedAt 为该阶段在本地根事务提交的时间戳。
	CommittedAt *time.Time
}

// Result 将已提交的阶段快照转换为领域结果，不暴露存储可变字节。
func (p PhaseRecord) Result(txId, branchId, participantName, participantVersion string, phase transaction.Phase) *transaction.BranchResult {
	if p.Status == "" {
		return nil
	}
	res := &transaction.BranchResult{
		TransactionId:      txId,
		BranchId:           branchId,
		ParticipantName:    participantName,
		ParticipantVersion: participantVersion,
		Phase:              phase,
		Outcome:            p.Status,
		RejectionCode:      p.RejectionCode,
		RejectionMessage:   p.RejectionMessage,
		InputDigest:        p.InputDigest,
	}
	if p.OutputTypeId != "" {
		res.Output = &transaction.PayloadEnvelope{
			TypeId:        p.OutputTypeId,
			Value:         append([]byte(nil), p.OutputBytes...),
			SchemaVersion: p.OutputSchemaVersion,
			SizeBytes:     uint32(len(p.OutputBytes)),
			SHA256Digest:  transaction.ComputePayloadDigest(p.OutputTypeId, p.OutputSchemaVersion, p.OutputBytes),
		}
	}
	if p.CommittedAt != nil {
		committedAt := p.CommittedAt.UTC()
		res.CommittedAt = &committedAt
	}
	return res
}

// BranchRecord 映射 sys_tx_participant_branch 持久化仲裁行。
type BranchRecord struct {
	// TransactionId 为全局事务唯一标识。
	TransactionId string
	// ParticipantName 为参与方逻辑处理器名称。
	ParticipantName string
	// BranchId 为事务内分支唯一标识。
	BranchId string
	// ParticipantVersion 为参与方处理器版本号。
	ParticipantVersion string
	// Mode 为分支所属事务模式（SAGA 或 TCC）。
	Mode transaction.Mode
	// EmptyCleanupRecorded 标记是否已记录空补偿/空取消以阻断迟到正向。
	EmptyCleanupRecorded bool
	// Forward 为正向阶段（Saga Execute / TCC Try）已提交快照。
	Forward PhaseRecord
	// Confirm 为二阶段确认（TCC Confirm）已提交快照。
	Confirm PhaseRecord
	// Reverse 为逆向清理（Saga Compensate / TCC Cancel）已提交快照。
	Reverse PhaseRecord
	// CreatedAt 为仲裁行创建时间。
	CreatedAt time.Time
	// UpdatedAt 为仲裁行最近更新时间。
	UpdatedAt time.Time
}

// BranchStore 抽象参与方本地仲裁持久化存储端口。
// 写路径必须在活跃 gormx 根事务上下文内调用，由 gormx 唯一提交或回滚。
type BranchStore interface {
	// EnsureAndLockInTx 先通过唯一插入/冲突路径建立仲裁对象，再行锁返回当前行状态。
	EnsureAndLockInTx(txCtx context.Context, txMgr tx.DBProvider, key BranchKey, mode transaction.Mode, version string, now time.Time) (*BranchRecord, error)
	// SaveInTx 在同一活跃根事务内更新已锁定的仲裁行。
	SaveInTx(txCtx context.Context, txMgr tx.DBProvider, rec *BranchRecord) error
	// GetReadOnly 只读查询已提交本地分支状态（供 GetBranch 查证，不创建行，不补造成功）。
	GetReadOnly(ctx context.Context, txMgr tx.DBProvider, key BranchKey) (*BranchRecord, bool, error)
}

// BranchKey 是参与方本地仲裁的唯一复合键 (transaction_id, participant_name, branch_id)。
type BranchKey struct {
	// TransactionId 为全局事务唯一标识。
	TransactionId string
	// ParticipantName 为参与方逻辑处理器名称。
	ParticipantName string
	// BranchId 为事务内分支唯一标识。
	BranchId string
}

func branchRecordFromModel(m entity.Branch) *BranchRecord {
	return &BranchRecord{
		TransactionId:        m.TransactionId,
		ParticipantName:      m.ParticipantName,
		BranchId:             m.BranchId,
		ParticipantVersion:   m.ParticipantVersion,
		Mode:                 transaction.Mode(m.Mode),
		EmptyCleanupRecorded: m.EmptyCleanupRecorded,
		Forward: PhaseRecord{
			Status:              transaction.OutcomeStatus(m.ForwardStatus),
			InputDigest:         m.ForwardInputDigest,
			RejectionCode:       m.ForwardRejectionCode,
			RejectionMessage:    m.ForwardRejectionMessage,
			OutputTypeId:        m.ForwardOutputTypeId,
			OutputSchemaVersion: m.ForwardOutputSchemaVersion,
			OutputBytes:         append([]byte(nil), m.ForwardOutputBytes...),
			CommittedAt:         m.ForwardCommittedAt,
		},
		Confirm: PhaseRecord{
			Status:              transaction.OutcomeStatus(m.ConfirmStatus),
			InputDigest:         m.ConfirmInputDigest,
			RejectionCode:       m.ConfirmRejectionCode,
			RejectionMessage:    m.ConfirmRejectionMessage,
			OutputTypeId:        m.ConfirmOutputTypeId,
			OutputSchemaVersion: m.ConfirmOutputSchemaVersion,
			OutputBytes:         append([]byte(nil), m.ConfirmOutputBytes...),
			CommittedAt:         m.ConfirmCommittedAt,
		},
		Reverse: PhaseRecord{
			Status:              transaction.OutcomeStatus(m.ReverseStatus),
			InputDigest:         m.ReverseInputDigest,
			RejectionCode:       m.ReverseRejectionCode,
			RejectionMessage:    m.ReverseRejectionMessage,
			OutputTypeId:        m.ReverseOutputTypeId,
			OutputSchemaVersion: m.ReverseOutputSchemaVersion,
			OutputBytes:         append([]byte(nil), m.ReverseOutputBytes...),
			CommittedAt:         m.ReverseCommittedAt,
		},
		CreatedAt: m.CreatedAt,
		UpdatedAt: m.UpdatedAt,
	}
}

func modelFromRecord(r *BranchRecord) *entity.Branch {
	return &entity.Branch{
		TransactionId:              r.TransactionId,
		ParticipantName:            r.ParticipantName,
		BranchId:                   r.BranchId,
		ParticipantVersion:         r.ParticipantVersion,
		Mode:                       string(r.Mode),
		EmptyCleanupRecorded:       r.EmptyCleanupRecorded,
		ForwardStatus:              string(r.Forward.Status),
		ForwardInputDigest:         r.Forward.InputDigest,
		ForwardRejectionCode:       r.Forward.RejectionCode,
		ForwardRejectionMessage:    r.Forward.RejectionMessage,
		ForwardOutputTypeId:        r.Forward.OutputTypeId,
		ForwardOutputSchemaVersion: r.Forward.OutputSchemaVersion,
		ForwardOutputBytes:         r.Forward.OutputBytes,
		ForwardCommittedAt:         r.Forward.CommittedAt,
		ConfirmStatus:              string(r.Confirm.Status),
		ConfirmInputDigest:         r.Confirm.InputDigest,
		ConfirmRejectionCode:       r.Confirm.RejectionCode,
		ConfirmRejectionMessage:    r.Confirm.RejectionMessage,
		ConfirmOutputTypeId:        r.Confirm.OutputTypeId,
		ConfirmOutputSchemaVersion: r.Confirm.OutputSchemaVersion,
		ConfirmOutputBytes:         r.Confirm.OutputBytes,
		ConfirmCommittedAt:         r.Confirm.CommittedAt,
		ReverseStatus:              string(r.Reverse.Status),
		ReverseInputDigest:         r.Reverse.InputDigest,
		ReverseRejectionCode:       r.Reverse.RejectionCode,
		ReverseRejectionMessage:    r.Reverse.RejectionMessage,
		ReverseOutputTypeId:        r.Reverse.OutputTypeId,
		ReverseOutputSchemaVersion: r.Reverse.OutputSchemaVersion,
		ReverseOutputBytes:         r.Reverse.OutputBytes,
		ReverseCommittedAt:         r.Reverse.CommittedAt,
		CreatedAt:                  r.CreatedAt,
		UpdatedAt:                  r.UpdatedAt,
	}
}

// PGStore 是基于 PostgreSQL 与 gormx/tx.DBProvider 的参与方本地仲裁存储。
// 只经 TxDB / DB 取句柄，绝不自行 Begin/Commit/Rollback。
type PGStore struct{}

// NewPGStore 创建 PostgreSQL 参与方仲裁存储。
func NewPGStore() *PGStore { return &PGStore{} }

func (s *PGStore) EnsureAndLockInTx(
	txCtx context.Context,
	txMgr tx.DBProvider,
	key BranchKey,
	mode transaction.Mode,
	version string,
	now time.Time,
) (*BranchRecord, error) {
	txDB, err := txMgr.TxDB(txCtx)
	if err != nil {
		return nil, err
	}
	now = now.UTC()
	seed := &entity.Branch{
		TransactionId:      key.TransactionId,
		ParticipantName:    key.ParticipantName,
		BranchId:           key.BranchId,
		ParticipantVersion: version,
		Mode:               string(mode),
		CreatedAt:          now,
		UpdatedAt:          now,
	}
	// 先通过唯一插入/冲突路径建立仲裁对象，杜绝对不存在行仅做无效 SELECT FOR UPDATE。
	if err := txDB.Clauses(clause.OnConflict{
		Columns: []clause.Column{
			{Name: "transaction_id"},
			{Name: "participant_name"},
			{Name: "branch_id"},
		},
		DoNothing: true,
	}).Create(seed).Error; err != nil {
		return nil, fmt.Errorf("%w: seed participant branch: %v", transaction.ErrRetryableFailure, err)
	}

	var locked entity.Branch
	if err := txDB.Clauses(clause.Locking{Strength: "UPDATE"}).
		Where("transaction_id = ? AND participant_name = ? AND branch_id = ?",
			key.TransactionId, key.ParticipantName, key.BranchId).
		First(&locked).Error; err != nil {
		return nil, fmt.Errorf("%w: lock participant branch: %v", transaction.ErrRetryableFailure, err)
	}
	return branchRecordFromModel(locked), nil
}

func (s *PGStore) SaveInTx(txCtx context.Context, txMgr tx.DBProvider, rec *BranchRecord) error {
	txDB, err := txMgr.TxDB(txCtx)
	if err != nil {
		return err
	}
	m := modelFromRecord(rec)
	if err := txDB.Save(m).Error; err != nil {
		return fmt.Errorf("%w: save participant branch: %v", transaction.ErrRetryableFailure, err)
	}
	return nil
}

func (s *PGStore) GetReadOnly(ctx context.Context, txMgr tx.DBProvider, key BranchKey) (*BranchRecord, bool, error) {
	db, err := txMgr.DB(ctx)
	if err != nil {
		return nil, false, err
	}
	var row entity.Branch
	err = db.Where("transaction_id = ? AND participant_name = ? AND branch_id = ?",
		key.TransactionId, key.ParticipantName, key.BranchId).
		First(&row).Error
	if err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return nil, false, nil
		}
		return nil, false, fmt.Errorf("%w: query participant branch: %v", transaction.ErrRetryableFailure, err)
	}
	return branchRecordFromModel(row), true, nil
}
