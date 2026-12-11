package transaction

import (
	"context"
	"fmt"
	"maps"
	"strings"

	"github.com/fireflycore/gormx/tx"
)

// PhaseHandler 为本地业务参与方阶段处理函数。
// 调用时 txCtx 已绑定参与方独占的 gormx 根事务（并受保存点隔离保护），业务通过同一 Manager 的 TxDB 落盘，
// 绝不自行 Begin/Commit/Rollback，也不接触底层 gRPC 或仲裁表 SQL。
type PhaseHandler func(txCtx context.Context, bctx BranchContext, input any) (BranchHandlerResult, error)

// PayloadSpec 定义阶段输入或输出允许的已注册业务类型与版本边界。
type PayloadSpec struct {
	// Codec 由业务接入层实现，声明稳定类型标识并编解码该类型。
	Codec PayloadCodec
	// SchemaVersion 为期望匹配的载荷版本号（默认 v1）。
	SchemaVersion string
	// MaxBytes 为允许的最大载荷字节数（默认 256 KiB）。
	MaxBytes int
}

func (s PayloadSpec) normalize() (PayloadSpec, error) {
	if s.Codec == nil || strings.TrimSpace(s.Codec.TypeId()) == "" {
		return PayloadSpec{}, fmt.Errorf("%w: payload codec and type ID are required", ErrInvalidArgument)
	}
	if strings.TrimSpace(s.SchemaVersion) == "" {
		s.SchemaVersion = DefaultSchemaVersion
	}
	if s.MaxBytes <= 0 {
		s.MaxBytes = DefaultMaxPayloadBytes
	}
	return s, nil
}

// SagaParticipantSpec 描述一个顺序 Saga 本地参与方的完整阶段注册契约（Execute 与 Compensate 缺一不可）。
type SagaParticipantSpec struct {
	// Name 为参与方稳定逻辑处理器名称。
	Name string
	// Version 为参与方处理器版本号。
	Version string
	// TxManager 为参与方独占的 gormx 根事务与保存点管理器。
	TxManager tx.SavePointManage
	// ExecuteInput 为正向 Execute 阶段的输入载荷白名单规范。
	ExecuteInput PayloadSpec
	// CompensateInput 为逆向 Compensate 阶段的可选输入规范；为空时复用 ExecuteInput。
	CompensateInput *PayloadSpec
	// Execute 为正向业务动作处理端口。
	Execute PhaseHandler
	// Compensate 为逆向补偿业务处理端口。
	Compensate PhaseHandler
}

// TCCParticipantSpec 描述一个顺序 TCC 本地参与方的完整阶段注册契约（Try / Confirm / Cancel 缺一不可）。
type TCCParticipantSpec struct {
	// Name 为参与方稳定逻辑处理器名称。
	Name string
	// Version 为参与方处理器版本号。
	Version string
	// TxManager 为参与方独占的 gormx 根事务与保存点管理器。
	TxManager tx.SavePointManage
	// TryInput 为一阶段 Try 的输入载荷白名单规范。
	TryInput PayloadSpec
	// ConfirmInput 为二阶段 Confirm 的可选输入规范；为空时复用 TryInput。
	ConfirmInput *PayloadSpec
	// CancelInput 为二阶段 Cancel 的可选输入规范；为空时复用 TryInput。
	CancelInput *PayloadSpec
	// Try 为一阶段资源预留业务端口。
	Try PhaseHandler
	// Confirm 为二阶段确认提交业务端口。
	Confirm PhaseHandler
	// Cancel 为二阶段取消释放业务端口。
	Cancel PhaseHandler
}

// RegisteredParticipant 是冻结后的不可变参与方契约视图，供本地参与方执行器分发调用。
type RegisteredParticipant struct {
	// Name 为参与方逻辑处理器名称。
	Name string
	// Version 为参与方处理器版本号。
	Version string
	// Mode 为参与方所属事务模式（SAGA 或 TCC）。
	Mode Mode
	// TxManager 为绑定的 gormx 本地事务管理器。
	TxManager tx.SavePointManage
	// PhaseSpecs 为各阶段对应的不可变输入规范与处理端口映射。
	PhaseSpecs map[Phase]RegisteredPhase
}

// RegisteredPhase 绑定单个阶段的输入类型校验规范与业务处理端口。
type RegisteredPhase struct {
	// Input 为该阶段入参的白名单校验规范。
	Input PayloadSpec
	// Handler 为该阶段绑定的业务端口函数。
	Handler PhaseHandler
}

// Declaration 描述 RegisterTransactions 接受的一条注册声明。
type Declaration func(*Registry) error

// Registry 保存应用组合根一次注册后的全部参与方契约，构造完成后不可变。
type Registry struct {
	// participants 以 "name@version" 为键保存全部已注册参与方契约。
	participants map[string]RegisteredParticipant
	// transactionManagers 按处理器名绑定查询数据库；同名多版本必须共享同一连接池。
	transactionManagers map[string]tx.SavePointManage
	// sealed 标记注册表是否已冻结，冻结后禁止继续修改。
	sealed bool
}

// RegisterTransactions 是应用组合根唯一的事务参与方注册入口，构造后冻结并校验缺失阶段、版本冲突与 payload 类型。
func RegisterTransactions(declarations ...Declaration) (*Registry, error) {
	r := &Registry{
		participants:        make(map[string]RegisteredParticipant),
		transactionManagers: make(map[string]tx.SavePointManage),
	}
	for _, decl := range declarations {
		if decl == nil {
			return nil, fmt.Errorf("%w: nil transaction declaration", ErrInvalidArgument)
		}
		if err := decl(r); err != nil {
			return nil, err
		}
	}
	r.sealed = true
	return r, nil
}

// RegisterSagaParticipant 声明一个 Saga 参与方（必须同时提供 Execute 与 Compensate）。
func RegisterSagaParticipant(spec SagaParticipantSpec) Declaration {
	return func(r *Registry) error {
		if r == nil || r.sealed {
			return fmt.Errorf("%w: transaction registry is immutable after construction", ErrInvalidArgument)
		}
		name := strings.TrimSpace(spec.Name)
		ver := strings.TrimSpace(spec.Version)
		if name == "" || ver == "" {
			return fmt.Errorf("%w: saga participant requires non-empty name and version", ErrInvalidArgument)
		}
		if spec.TxManager == nil {
			return fmt.Errorf("%w: saga participant %s@%s requires gormx tx.SavePointManage", ErrInvalidArgument, name, ver)
		}
		if spec.Execute == nil || spec.Compensate == nil {
			return fmt.Errorf("%w: saga participant %s@%s requires both Execute and Compensate handlers", ErrInvalidArgument, name, ver)
		}
		execIn, err := spec.ExecuteInput.normalize()
		if err != nil {
			return fmt.Errorf("saga participant %s@%s execute input: %w", name, ver, err)
		}
		compIn := execIn
		if spec.CompensateInput != nil {
			compIn, err = spec.CompensateInput.normalize()
			if err != nil {
				return fmt.Errorf("saga participant %s@%s compensate input: %w", name, ver, err)
			}
		}
		key := participantKey(name, ver)
		if _, dup := r.participants[key]; dup {
			return fmt.Errorf("%w: duplicate participant registration %s", ErrInvalidArgument, key)
		}
		if err := r.bindTransactionManager(name, spec.TxManager); err != nil {
			return err
		}
		r.participants[key] = RegisteredParticipant{
			Name:      name,
			Version:   ver,
			Mode:      ModeSaga,
			TxManager: spec.TxManager,
			PhaseSpecs: map[Phase]RegisteredPhase{
				PhaseSagaExecute: {
					Input:   execIn,
					Handler: spec.Execute,
				},
				PhaseSagaCompensate: {
					Input:   compIn,
					Handler: spec.Compensate,
				},
			},
		}
		return nil
	}
}

// RegisterTCCParticipant 声明一个 TCC 参与方（必须同时提供 Try、Confirm 与 Cancel）。
func RegisterTCCParticipant(spec TCCParticipantSpec) Declaration {
	return func(r *Registry) error {
		if r == nil || r.sealed {
			return fmt.Errorf("%w: transaction registry is immutable after construction", ErrInvalidArgument)
		}
		name := strings.TrimSpace(spec.Name)
		ver := strings.TrimSpace(spec.Version)
		if name == "" || ver == "" {
			return fmt.Errorf("%w: tcc participant requires non-empty name and version", ErrInvalidArgument)
		}
		if spec.TxManager == nil {
			return fmt.Errorf("%w: tcc participant %s@%s requires gormx tx.SavePointManage", ErrInvalidArgument, name, ver)
		}
		if spec.Try == nil || spec.Confirm == nil || spec.Cancel == nil {
			return fmt.Errorf("%w: tcc participant %s@%s requires Try, Confirm, and Cancel handlers", ErrInvalidArgument, name, ver)
		}
		tryIn, err := spec.TryInput.normalize()
		if err != nil {
			return fmt.Errorf("tcc participant %s@%s try input: %w", name, ver, err)
		}
		confirmIn := tryIn
		if spec.ConfirmInput != nil {
			confirmIn, err = spec.ConfirmInput.normalize()
			if err != nil {
				return fmt.Errorf("tcc participant %s@%s confirm input: %w", name, ver, err)
			}
		}
		cancelIn := tryIn
		if spec.CancelInput != nil {
			cancelIn, err = spec.CancelInput.normalize()
			if err != nil {
				return fmt.Errorf("tcc participant %s@%s cancel input: %w", name, ver, err)
			}
		}
		key := participantKey(name, ver)
		if _, dup := r.participants[key]; dup {
			return fmt.Errorf("%w: duplicate participant registration %s", ErrInvalidArgument, key)
		}
		if err := r.bindTransactionManager(name, spec.TxManager); err != nil {
			return err
		}
		r.participants[key] = RegisteredParticipant{
			Name:      name,
			Version:   ver,
			Mode:      ModeTCC,
			TxManager: spec.TxManager,
			PhaseSpecs: map[Phase]RegisteredPhase{
				PhaseTCCTry: {
					Input:   tryIn,
					Handler: spec.Try,
				},
				PhaseTCCConfirm: {
					Input:   confirmIn,
					Handler: spec.Confirm,
				},
				PhaseTCCCancel: {
					Input:   cancelIn,
					Handler: spec.Cancel,
				},
			},
		}
		return nil
	}
}

// Lookup 按参与方名、版本、模式和阶段严格查找已注册处理器，禁止任意反射分发。
func (r *Registry) Lookup(name, version string, mode Mode, phase Phase) (RegisteredParticipant, RegisteredPhase, error) {
	if r == nil {
		return RegisteredParticipant{}, RegisteredPhase{}, ErrUnregisteredHandler
	}
	p, ok := r.participants[participantKey(name, version)]
	if !ok {
		return RegisteredParticipant{}, RegisteredPhase{}, fmt.Errorf("%w: %s@%s", ErrUnregisteredHandler, name, version)
	}
	if p.Mode != mode {
		return RegisteredParticipant{}, RegisteredPhase{}, fmt.Errorf("%w: %s@%s registered as %s, got %s", ErrPhaseConflict, name, version, p.Mode, mode)
	}
	phaseSpec, ok := p.PhaseSpecs[phase]
	if !ok {
		return RegisteredParticipant{}, RegisteredPhase{}, fmt.Errorf("%w: %s@%s has no phase %s", ErrUnregisteredHandler, name, version, phase)
	}
	// 返回的视图允许调用方持有和检查，不能借此修改冻结后的内部阶段映射。
	p.PhaseSpecs = maps.Clone(p.PhaseSpecs)
	return p, phaseSpec, nil
}

// TransactionManagerFor 返回指定参与方名绑定的本地事务管理器，供无版本参数的 GetBranch 查询。
func (r *Registry) TransactionManagerFor(name string) (tx.SavePointManage, bool) {
	if r == nil {
		return nil, false
	}
	manager, found := r.transactionManagers[name]
	return manager, found
}

func (r *Registry) bindTransactionManager(name string, manager tx.SavePointManage) error {
	existing, found := r.transactionManagers[name]
	if !found {
		r.transactionManagers[name] = manager
		return nil
	}
	existingRoot, err := existing.DB(context.Background())
	if err != nil {
		return fmt.Errorf("%w: participant %q database: %w", ErrInvalidArgument, name, err)
	}
	root, err := manager.DB(context.Background())
	if err != nil {
		return fmt.Errorf("%w: participant %q database: %w", ErrInvalidArgument, name, err)
	}
	if existingRoot == nil || root == nil {
		return fmt.Errorf("%w: participant %q requires a root database", ErrInvalidArgument, name)
	}
	existingPool, err := existingRoot.DB()
	if err != nil {
		return fmt.Errorf("%w: participant %q database pool: %w", ErrInvalidArgument, name, err)
	}
	pool, err := root.DB()
	if err != nil {
		return fmt.Errorf("%w: participant %q database pool: %w", ErrInvalidArgument, name, err)
	}
	if pool == nil || existingPool != pool {
		return fmt.Errorf("%w: participant %q versions must share one database pool", ErrInvalidArgument, name)
	}
	return nil
}

func participantKey(name, version string) string {
	return name + "@" + version
}
