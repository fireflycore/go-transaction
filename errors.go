package transaction

import (
	"errors"
	"fmt"
	"strings"
)

var (
	ErrInvalidArgument         = errors.New("transaction: invalid argument")
	ErrRequestConflict         = errors.New("transaction: request_id already exists with different canonical request")
	ErrTransactionNotFound     = errors.New("transaction: transaction not found")
	ErrBranchNotFound          = errors.New("transaction: branch not found")
	ErrCancelNotAllowed        = errors.New("transaction: cancel is not allowed in current status")
	ErrUnregisteredHandler     = errors.New("transaction: unregistered participant handler or version")
	ErrUnregisteredPayloadType = errors.New("transaction: unregistered payload type or schema version")
	ErrPayloadDigestMismatch   = errors.New("transaction: payload digest mismatch")
	ErrPayloadSizeExceeded     = errors.New("transaction: payload size exceeds configured limit")
	ErrPhaseConflict           = errors.New("transaction: illegal branch phase transition or conflict")
	ErrEmptyCleanupBlocked     = errors.New("transaction: forward execution blocked by persisted empty cleanup")
	ErrExternalTxActive        = errors.New("transaction: participant execution requires independent root gormx transaction")
	ErrRetryableFailure        = errors.New("transaction: retryable transient failure")
	ErrCommitUncertain         = errors.New("transaction: local commit outcome is uncertain")
	ErrTimeoutUncertain        = errors.New("transaction: rpc timeout with uncertain outcome")
)

// RejectionError 表示确定性业务拒绝（例如余额不足、库存不足、业务状态非法）。
// 参与方执行器将通过 gormx/tx.InSavePoint 回滚本次业务写入与钩子，在父事务落盘 REJECTED 结果后再返回。
type RejectionError struct {
	// Code 为稳定的业务拒绝码（供上游分支判定与观测）。
	Code string
	// Message 为可读业务拒绝原因说明。
	Message string
	// Cause 为可选底层原因错误。
	Cause error
}

// NewRejection 构造确定性业务拒绝。
func NewRejection(code, message string) *RejectionError {
	return &RejectionError{
		Code:    strings.TrimSpace(code),
		Message: strings.TrimSpace(message),
	}
}

func (e *RejectionError) Error() string {
	if e == nil {
		return "transaction: business rejected"
	}
	if e.Code != "" && e.Message != "" {
		return fmt.Sprintf("transaction: rejected [%s]: %s", e.Code, e.Message)
	}
	if e.Code != "" {
		return fmt.Sprintf("transaction: rejected [%s]", e.Code)
	}
	return "transaction: rejected: " + e.Message
}

func (e *RejectionError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.Cause
}

// AsRejection 判断错误是否为确定性业务拒绝并提取结构化拒绝详情。
func AsRejection(err error) (*RejectionError, bool) {
	if err == nil {
		return nil, false
	}
	var target *RejectionError
	if errors.As(err, &target) && target != nil {
		return target, true
	}
	return nil, false
}

// IsRetryableOrUncertain 判断适配器归一化后的错误是否允许沿原身份重试或查证。
func IsRetryableOrUncertain(err error) bool {
	return errors.Is(err, ErrRetryableFailure) || errors.Is(err, ErrCommitUncertain) || errors.Is(err, ErrTimeoutUncertain)
}
