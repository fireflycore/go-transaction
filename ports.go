package transaction

import (
	"context"
	"time"
)

// Coordinator 由应用注入的协调器端口实现；传输适配器负责协议转换和错误归一化。
// Submission 在一次提交的全部重试中保持不变，端口不得修改请求。
type Coordinator interface {
	Submit(context.Context, *Submission) (*TransactionRecord, bool, error)
	Get(context.Context, Lookup) (*TransactionRecord, error)
	Cancel(context.Context, Lookup, string) (*TransactionRecord, error)
	List(context.Context, ListFilter) ([]*TransactionRecord, string, error)
}

// Participant 是本地参与方端口，可通过应用选择的传输适配器对外提供服务。
type Participant interface {
	ExecuteBranch(context.Context, *ExecuteBranchRequest) (*ExecuteBranchResponse, error)
	GetBranch(context.Context, *GetBranchRequest) (*GetBranchResponse, error)
}

// PayloadCodec 由业务接入层实现，可选择 Protobuf、JSON 或其他确定性编码。
// TypeId 必须稳定，方法应支持并发调用；同一业务值编码为相同字节，并拒绝类型不符的值。
type PayloadCodec interface {
	TypeId() string
	Encode(value any) ([]byte, error)
	Decode(data []byte) (any, error)
}

// PayloadEnvelope 为普通 Go 载荷快照；不引用任何服务协议或序列化运行时。
type PayloadEnvelope struct {
	TypeId        string
	SchemaVersion string
	Value         []byte
	SizeBytes     uint32
	SHA256Digest  string
}

// Submission 是客户端校验、编码后传给协调器端口的固定提交内容。
type Submission struct {
	Scope         Scope
	RequestId     string
	Mode          Mode
	FlowName      string
	FlowVersion   string
	DeadlineAt    time.Time
	CorrelationId string
	TraceParent   string
	Branches      []BranchSubmission
}

// BranchSubmission 保存按顺序执行的分支及各阶段已编码输入。
type BranchSubmission struct {
	BranchId           string
	Seq                uint32
	ParticipantService string
	ParticipantName    string
	ParticipantVersion string
	ForwardInput       *PayloadEnvelope
	ConfirmInput       *PayloadEnvelope
	ReverseInput       *PayloadEnvelope
}

// Lookup 按全局 Id 或 Scope + RequestId 定位事务，二者必须且只能提供一种。
type Lookup struct {
	TransactionId string
	Scope         Scope
	RequestId     string
}

type ExecuteBranchRequest struct {
	TransactionId      string
	BranchId           string
	Mode               Mode
	FlowName           string
	FlowVersion        string
	ParticipantName    string
	ParticipantVersion string
	Phase              Phase
	AttemptNo          uint32
	Input              *PayloadEnvelope
	CorrelationId      string
	TraceParent        string
}

type ExecuteBranchResponse struct {
	Result   *BranchResult
	Replayed bool
}

type GetBranchRequest struct {
	TransactionId   string
	ParticipantName string
	BranchId        string
	Phase           Phase
}

type GetBranchResponse struct {
	Found                bool
	Mode                 Mode
	ParticipantVersion   string
	EmptyCleanupRecorded bool
	RequestedPhaseResult *BranchResult
	ForwardResult        *BranchResult
	ConfirmResult        *BranchResult
	ReverseResult        *BranchResult
}

// BranchResult 只描述已提交的阶段结果；网络故障通过 error 返回。
type BranchResult struct {
	TransactionId      string
	BranchId           string
	ParticipantName    string
	ParticipantVersion string
	Phase              Phase
	Outcome            OutcomeStatus
	RejectionCode      string
	RejectionMessage   string
	Output             *PayloadEnvelope
	InputDigest        string
	CommittedAt        *time.Time
}

type BranchStatus string

const (
	BranchPending          BranchStatus = "PENDING"
	BranchForwardIntended  BranchStatus = "FORWARD_INTENDED"
	BranchForwardSucceeded BranchStatus = "FORWARD_SUCCEEDED"
	BranchForwardRejected  BranchStatus = "FORWARD_REJECTED"
	BranchConfirmIntended  BranchStatus = "CONFIRM_INTENDED"
	BranchConfirmed        BranchStatus = "CONFIRMED"
	BranchReverseIntended  BranchStatus = "REVERSE_INTENDED"
	BranchReversed         BranchStatus = "REVERSED"
	BranchEmptyReversed    BranchStatus = "EMPTY_REVERSED"
)

type BranchRecord struct {
	BranchId           string
	Seq                uint32
	ParticipantService string
	ParticipantName    string
	ParticipantVersion string
	Status             BranchStatus
	LastPhase          Phase
	LastOutcome        OutcomeStatus
	LastErrorCode      string
	LastErrorMessage   string
	AttemptCount       uint32
	ForwardResult      *BranchResult
	ConfirmResult      *BranchResult
	ReverseResult      *BranchResult
	UpdatedAt          *time.Time
}

// TransactionRecord 为协调器当前持久状态的领域视图，不代表业务已经成功。
type TransactionRecord struct {
	TransactionId    string
	Scope            Scope
	RequestId        string
	Mode             Mode
	FlowName         string
	FlowVersion      string
	Status           Status
	Decision         Decision
	DecisionReason   string
	CorrelationId    string
	TraceParent      string
	RequestDigest    string
	LastErrorCode    string
	LastErrorMessage string
	RecoveryReason   string
	ClaimEpoch       uint64
	DeadlineAt       *time.Time
	NextRetryAt      *time.Time
	CreatedAt        *time.Time
	UpdatedAt        *time.Time
	FinishedAt       *time.Time
	Branches         []BranchRecord
}
