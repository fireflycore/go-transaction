package transaction

import (
	"time"
)

// DefaultSchemaVersion 为业务载荷默认结构版本。
const DefaultSchemaVersion = "v1"

// DefaultMaxPayloadBytes 为默认单条分支载荷最大字节数（256 KiB）。
const DefaultMaxPayloadBytes = 256 * 1024

// Mode 表示分布式事务模式（Saga 或 TCC）。
type Mode string

const (
	ModeSaga Mode = "SAGA"
	ModeTCC  Mode = "TCC"
)

// Status 表示全局事务的持久化状态。
type Status string

const (
	StatusRunning      Status = "RUNNING"
	StatusCompensating Status = "COMPENSATING"
	StatusCompensated  Status = "COMPENSATED"
	StatusTrying       Status = "TRYING"
	StatusConfirming   Status = "CONFIRMING"
	StatusCancelling   Status = "CANCELLING"
	StatusSucceeded    Status = "SUCCEEDED"
	StatusCancelled    Status = "CANCELLED"
)

// IsTerminal 返回全局事务是否已达最终状态。
func (s Status) IsTerminal() bool {
	return s == StatusSucceeded || s == StatusCompensated || s == StatusCancelled
}

// Decision 表示协调器持久化后的全局决定。
type Decision string

const (
	DecisionPending    Decision = "PENDING"
	DecisionConfirm    Decision = "CONFIRM"
	DecisionCancel     Decision = "CANCEL"
	DecisionCompensate Decision = "COMPENSATE"
	DecisionComplete   Decision = "COMPLETE"
)

// Phase 表示参与方执行的分支阶段。
type Phase string

const (
	PhaseSagaExecute    Phase = "SAGA_EXECUTE"
	PhaseSagaCompensate Phase = "SAGA_COMPENSATE"
	PhaseTCCTry         Phase = "TCC_TRY"
	PhaseTCCConfirm     Phase = "TCC_CONFIRM"
	PhaseTCCCancel      Phase = "TCC_CANCEL"
)

// OutcomeStatus 表示参与方阶段的结构化结果分类。
type OutcomeStatus string

const (
	OutcomeSucceeded      OutcomeStatus = "SUCCEEDED"
	OutcomeRejected       OutcomeStatus = "REJECTED"
	OutcomeEmptyCleanup   OutcomeStatus = "EMPTY_CLEANUP"
	OutcomeRetryableError OutcomeStatus = "RETRYABLE_ERROR"
	OutcomeUncertain      OutcomeStatus = "UNCERTAIN"
	OutcomeConflict       OutcomeStatus = "CONFLICT"
)

// Scope 定义全局幂等键 request_id 的唯一作用域。
type Scope struct {
	// Namespace 为所属业务命名空间（如 lhdht）。
	Namespace string
	// Env 为运行环境标识（如 dev、staging、prod）。
	Env string
	// CallerService 为发起事务的调用方稳定服务名。
	CallerService string
}

// BranchInput 描述客户端提交事务时的单个顺序分支输入。
type BranchInput struct {
	// BranchId 为事务内唯一的分支标识。
	BranchId string
	// ParticipantService 为承接该分支的目标参与方服务名。
	ParticipantService string
	// ParticipantName 为目标参与方内部注册的处理器名称。
	ParticipantName string
	// ParticipantVersion 为目标参与方处理器版本号。
	ParticipantVersion string
	// ForwardInput 为 Saga Execute 或 TCC Try 阶段已编码并带类型/版本/摘要的输入。
	ForwardInput *PayloadEnvelope
	// ConfirmInput 为 TCC Confirm 可选输入；为空时复用 ForwardInput。
	ConfirmInput *PayloadEnvelope
	// ReverseInput 为 Saga Compensate 或 TCC Cancel 可选输入；为空时复用 ForwardInput。
	ReverseInput *PayloadEnvelope
}

// SubmitRequest 描述客户端提交顺序 Saga 或 TCC 事务的规范请求。
// RequestId 与 DeadlineAt 属于请求固定内容，重试必须复用同一请求对象，绝不重新生成。
type SubmitRequest struct {
	// Scope 为幂等键归属的唯一作用域。
	Scope Scope
	// RequestId 为作用域内唯一的幂等提交标识。
	RequestId string
	// FlowName 为逻辑业务流程名称。
	FlowName string
	// FlowVersion 为逻辑业务流程版本号。
	FlowVersion string
	// DeadlineAt 为固定的一阶段截止时间（可选，纳入规范请求摘要）。
	DeadlineAt time.Time
	// CorrelationId 为跨服务排障追踪的业务关联标识。
	CorrelationId string
	// TraceParent 为安全 W3C TraceContext 传播引用（不含认证凭据）。
	TraceParent string
	// Branches 为提交时固定下来的顺序分支集合。
	Branches []BranchInput
}

// BranchContext 传递给本地参与方业务端口的上下文元数据（不含旧用户 Token/AuthzSign）。
type BranchContext struct {
	// TransactionId 为所属全局事务唯一标识。
	TransactionId string
	// BranchId 为事务内分支唯一标识。
	BranchId string
	// Mode 为所属事务模式（SAGA 或 TCC）。
	Mode Mode
	// FlowName 为业务流程名称。
	FlowName string
	// FlowVersion 为业务流程版本号。
	FlowVersion string
	// ParticipantName 为当前执行的参与方处理器名称。
	ParticipantName string
	// ParticipantVersion 为当前执行的参与方处理器版本。
	ParticipantVersion string
	// Phase 为当前正在执行的事务阶段。
	Phase Phase
	// AttemptNo 为协调器发起的当前尝试序号（从 1 开始）。
	AttemptNo uint32
	// CorrelationId 为透传的业务关联标识。
	CorrelationId string
	// TraceParent 为透传的安全 W3C TraceContext 引用。
	TraceParent string
}

// BranchHandlerResult 描述参与方业务端口返回的已提交阶段结果。
// 返回 *RejectionError 表示确定性业务拒绝（经保存点回滚业务与钩子并在父事务落盘）。
type BranchHandlerResult struct {
	// Output 为阶段执行成功后返回的可选已编码业务输出。
	Output *PayloadEnvelope
}

// ListFilter 描述运维查询条件，分页有界（默认 20，最大 100）。
type ListFilter struct {
	// Scope 为可选作用域精确过滤条件。
	Scope *Scope
	// Statuses 为可选全局事务状态集合过滤条件。
	Statuses []Status
	// Mode 为可选事务模式过滤条件。
	Mode Mode
	// FlowName 为可选流程名称精确过滤条件。
	FlowName string
	// CreatedAfter 为可选创建时间下界（含）。
	CreatedAfter *time.Time
	// CreatedBefore 为可选创建时间上界（不含）。
	CreatedBefore *time.Time
	// PageSize 为每页返回条数上限（最大 100）。
	PageSize uint32
	// PageToken 为上一页返回的不透明游标令牌。
	PageToken string
}
