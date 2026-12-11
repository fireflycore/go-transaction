package client

import (
	"context"
	"fmt"
	"strings"
	"time"

	transaction "github.com/fireflycore/go-transaction"
)

// Config 配置事务客户端重试与等待参数。
type Config struct {
	// MaxSubmitAttempts 为同一次提交遇到暂态/未明错误时的最大幂等重试次数。
	MaxSubmitAttempts int
	// RetryBackoff 为提交幂等重试之间的基础退避间隔。
	RetryBackoff time.Duration
	// MaxPayloadBytes 为单条分支输入载荷允许的最大字节数。
	MaxPayloadBytes int
	// DefaultPollWait 为 Wait 方法轮询全局事务状态的默认间隔。
	DefaultPollWait time.Duration
}

// DefaultConfig 返回幂等提交重试、载荷大小和结果轮询的默认参数。
func DefaultConfig() Config {
	return Config{
		MaxSubmitAttempts: 3,
		RetryBackoff:      100 * time.Millisecond,
		MaxPayloadBytes:   transaction.DefaultMaxPayloadBytes,
		DefaultPollWait:   150 * time.Millisecond,
	}
}

// Client 通过注入的协调器端口提交、查询事务；不选择传输协议或服务提供方。
type Client struct {
	coordinator transaction.Coordinator
	cfg         Config
}

// New 由应用组合根注入协调器适配器，基础库不自行创建网络连接。
func New(coordinator transaction.Coordinator, cfg ...Config) (*Client, error) {
	if coordinator == nil {
		return nil, fmt.Errorf("%w: nil coordinator", transaction.ErrInvalidArgument)
	}
	c := DefaultConfig()
	if len(cfg) > 0 {
		if cfg[0].MaxSubmitAttempts > 0 {
			c.MaxSubmitAttempts = cfg[0].MaxSubmitAttempts
		}
		if cfg[0].RetryBackoff > 0 {
			c.RetryBackoff = cfg[0].RetryBackoff
		}
		if cfg[0].MaxPayloadBytes > 0 {
			c.MaxPayloadBytes = cfg[0].MaxPayloadBytes
		}
		if cfg[0].DefaultPollWait > 0 {
			c.DefaultPollWait = cfg[0].DefaultPollWait
		}
	}
	return &Client{
		coordinator: coordinator,
		cfg:         c,
	}, nil
}

// SubmitSaga 使用显式 Saga 模式提交；已受理不等于业务已完成。
func (c *Client) SubmitSaga(ctx context.Context, req transaction.SubmitRequest) (*transaction.TransactionRecord, bool, error) {
	return c.submit(ctx, transaction.ModeSaga, req)
}

// SubmitTCC 使用显式 TCC 模式提交。
func (c *Client) SubmitTCC(ctx context.Context, req transaction.SubmitRequest) (*transaction.TransactionRecord, bool, error) {
	return c.submit(ctx, transaction.ModeTCC, req)
}

func (c *Client) submit(ctx context.Context, mode transaction.Mode, req transaction.SubmitRequest) (*transaction.TransactionRecord, bool, error) {
	submission, err := c.buildSubmission(mode, req)
	if err != nil {
		return nil, false, err
	}
	// 只校验并复制一次载荷，沿原身份重试，避免重读业务载荷或重建截止时间。
	for attempt := 1; ; attempt++ {
		if err := ctx.Err(); err != nil {
			return nil, false, err
		}
		record, deduplicated, err := c.coordinator.Submit(ctx, submission)
		if err == nil {
			if record == nil {
				return nil, false, fmt.Errorf("%w: coordinator returned no transaction", transaction.ErrInvalidArgument)
			}
			return record, deduplicated, nil
		}
		if ctx.Err() != nil {
			return nil, false, ctx.Err()
		}
		if !transaction.IsRetryableOrUncertain(err) || attempt >= c.cfg.MaxSubmitAttempts {
			return nil, false, err
		}
		timer := time.NewTimer(c.cfg.RetryBackoff * time.Duration(attempt))
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil, false, ctx.Err()
		case <-timer.C:
		}
	}
}

func (c *Client) buildSubmission(mode transaction.Mode, req transaction.SubmitRequest) (*transaction.Submission, error) {
	if strings.TrimSpace(req.Scope.Namespace) == "" ||
		strings.TrimSpace(req.Scope.Env) == "" ||
		strings.TrimSpace(req.Scope.CallerService) == "" {
		return nil, fmt.Errorf("%w: scope (namespace, env, caller_service) is required", transaction.ErrInvalidArgument)
	}
	if strings.TrimSpace(req.RequestId) == "" {
		return nil, fmt.Errorf("%w: request_id is required", transaction.ErrInvalidArgument)
	}
	if strings.TrimSpace(req.FlowName) == "" || strings.TrimSpace(req.FlowVersion) == "" {
		return nil, fmt.Errorf("%w: flow_name and flow_version are required", transaction.ErrInvalidArgument)
	}
	if len(req.Branches) == 0 || len(req.Branches) > 64 {
		return nil, fmt.Errorf("%w: between 1 and 64 sequential branches are required", transaction.ErrInvalidArgument)
	}

	branches := make([]transaction.BranchSubmission, 0, len(req.Branches))
	seenBranchIds := make(map[string]struct{}, len(req.Branches))
	for i, b := range req.Branches {
		if strings.TrimSpace(b.BranchId) == "" {
			return nil, fmt.Errorf("%w: branch[%d] branch_id is required", transaction.ErrInvalidArgument, i)
		}
		if _, dup := seenBranchIds[b.BranchId]; dup {
			return nil, fmt.Errorf("%w: duplicate branch_id %q", transaction.ErrInvalidArgument, b.BranchId)
		}
		seenBranchIds[b.BranchId] = struct{}{}
		if strings.TrimSpace(b.ParticipantService) == "" ||
			strings.TrimSpace(b.ParticipantName) == "" ||
			strings.TrimSpace(b.ParticipantVersion) == "" {
			return nil, fmt.Errorf("%w: branch %q requires participant_service, participant_name, and participant_version", transaction.ErrInvalidArgument, b.BranchId)
		}
		fwdEnv, err := c.copyPayload(b.ForwardInput)
		if err != nil {
			return nil, fmt.Errorf("branch %q forward_input: %w", b.BranchId, err)
		}
		var confEnv *transaction.PayloadEnvelope
		if b.ConfirmInput != nil {
			confEnv, err = c.copyPayload(b.ConfirmInput)
			if err != nil {
				return nil, fmt.Errorf("branch %q confirm_input: %w", b.BranchId, err)
			}
		}
		var revEnv *transaction.PayloadEnvelope
		if b.ReverseInput != nil {
			revEnv, err = c.copyPayload(b.ReverseInput)
			if err != nil {
				return nil, fmt.Errorf("branch %q reverse_input: %w", b.BranchId, err)
			}
		}
		branches = append(branches, transaction.BranchSubmission{
			BranchId:           b.BranchId,
			Seq:                uint32(i + 1),
			ParticipantService: b.ParticipantService,
			ParticipantName:    b.ParticipantName,
			ParticipantVersion: b.ParticipantVersion,
			ForwardInput:       fwdEnv,
			ConfirmInput:       confEnv,
			ReverseInput:       revEnv,
		})
	}

	return &transaction.Submission{
		Scope:         req.Scope,
		RequestId:     req.RequestId,
		Mode:          mode,
		FlowName:      req.FlowName,
		FlowVersion:   req.FlowVersion,
		DeadlineAt:    req.DeadlineAt.UTC(),
		CorrelationId: req.CorrelationId,
		TraceParent:   req.TraceParent,
		Branches:      branches,
	}, nil
}

// Get 按全局事务 Id 查询当前持久状态。
func (c *Client) Get(ctx context.Context, transactionId string) (*transaction.TransactionRecord, error) {
	if strings.TrimSpace(transactionId) == "" {
		return nil, fmt.Errorf("%w: transaction_id is required", transaction.ErrInvalidArgument)
	}
	return c.coordinator.Get(ctx, transaction.Lookup{TransactionId: transactionId})
}

// GetByRequestId 在提交响应丢失后按原请求身份查证。
func (c *Client) GetByRequestId(ctx context.Context, scope transaction.Scope, requestId string) (*transaction.TransactionRecord, error) {
	if strings.TrimSpace(scope.Namespace) == "" || strings.TrimSpace(scope.Env) == "" || strings.TrimSpace(scope.CallerService) == "" || strings.TrimSpace(requestId) == "" {
		return nil, fmt.Errorf("%w: scope and request_id are required", transaction.ErrInvalidArgument)
	}
	return c.coordinator.Get(ctx, transaction.Lookup{Scope: scope, RequestId: requestId})
}

// Cancel 请求取消；受理不等于清理已完成。
func (c *Client) Cancel(ctx context.Context, transactionId, reason string) (*transaction.TransactionRecord, error) {
	if strings.TrimSpace(transactionId) == "" {
		return nil, fmt.Errorf("%w: transaction_id is required", transaction.ErrInvalidArgument)
	}
	return c.coordinator.Cancel(ctx, transaction.Lookup{TransactionId: transactionId}, reason)
}

// List 执行有界分页查询。
func (c *Client) List(ctx context.Context, filter transaction.ListFilter) ([]*transaction.TransactionRecord, string, error) {
	return c.coordinator.List(ctx, filter)
}

// Wait 有界等待终态；取消上下文只停止等待，不取消已受理事务。
func (c *Client) Wait(ctx context.Context, transactionId string, pollInterval time.Duration) (*transaction.TransactionRecord, error) {
	if pollInterval <= 0 {
		pollInterval = c.cfg.DefaultPollWait
	}
	var last *transaction.TransactionRecord
	for {
		if err := ctx.Err(); err != nil {
			return last, err
		}
		record, err := c.Get(ctx, transactionId)
		if ctx.Err() != nil {
			return last, ctx.Err()
		}
		if err == nil {
			if record == nil {
				return last, fmt.Errorf("%w: coordinator returned no transaction", transaction.ErrInvalidArgument)
			}
			last = record
			if record.Status.IsTerminal() {
				return record, nil
			}
		} else if !transaction.IsRetryableOrUncertain(err) {
			return last, err
		}
		timer := time.NewTimer(pollInterval)
		select {
		case <-ctx.Done():
			timer.Stop()
			return last, ctx.Err()
		case <-timer.C:
		}
	}
}

// copyPayload 校验并复制调用方提供的载荷，使一次提交中的重试不受外部修改影响。
func (c *Client) copyPayload(value *transaction.PayloadEnvelope) (*transaction.PayloadEnvelope, error) {
	if _, err := transaction.ValidatePayloadEnvelope(value, "", "", c.cfg.MaxPayloadBytes); err != nil {
		return nil, err
	}
	snapshot := *value
	snapshot.Value = append([]byte(nil), value.Value...)
	return &snapshot, nil
}
