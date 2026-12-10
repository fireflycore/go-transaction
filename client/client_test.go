package client_test

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"testing"
	"time"

	transaction "github.com/fireflycore/go-transaction"
	"github.com/fireflycore/go-transaction/client"
)

type coordinatorPort struct {
	submit func(context.Context, *transaction.Submission) (*transaction.TransactionRecord, bool, error)
	get    func(context.Context, transaction.Lookup) (*transaction.TransactionRecord, error)
	cancel int
}

func (p *coordinatorPort) Submit(ctx context.Context, req *transaction.Submission) (*transaction.TransactionRecord, bool, error) {
	return p.submit(ctx, req)
}

func (p *coordinatorPort) Get(ctx context.Context, lookup transaction.Lookup) (*transaction.TransactionRecord, error) {
	return p.get(ctx, lookup)
}

func (p *coordinatorPort) Cancel(context.Context, transaction.Lookup, string) (*transaction.TransactionRecord, error) {
	p.cancel++
	return nil, transaction.ErrCancelNotAllowed
}

func (p *coordinatorPort) List(context.Context, transaction.ListFilter) ([]*transaction.TransactionRecord, string, error) {
	return nil, "", nil
}

func TestClientUsesInjectedPortAndFreezesPayloadBeforeRetry(t *testing.T) {
	payload, err := transaction.PackPayload("original", stringCodec{}, "v1", 0)
	if err != nil {
		t.Fatal(err)
	}
	request := transaction.SubmitRequest{
		Scope:       transaction.Scope{Namespace: "test", Env: "dev", CallerService: "order"},
		RequestID:   "stable-request",
		FlowName:    "checkout",
		FlowVersion: "v1",
		DeadlineAt:  time.Now().UTC().Add(time.Minute),
		Branches: []transaction.BranchInput{{
			BranchID: "b1", ParticipantService: "inventory", ParticipantName: "reserve", ParticipantVersion: "v1", ForwardInput: payload,
		}},
	}
	var first *transaction.Submission
	var attempts int
	port := &coordinatorPort{}
	port.submit = func(_ context.Context, req *transaction.Submission) (*transaction.TransactionRecord, bool, error) {
		attempts++
		if attempts == 1 {
			first = req
			payload.Value[0] ^= 1
			return nil, false, transaction.ErrTimeoutUncertain
		}
		if req != first || req.RequestID != request.RequestID || !req.DeadlineAt.Equal(request.DeadlineAt) || req.Mode != transaction.ModeTCC {
			t.Fatal("retry rebuilt the submission or changed its identity")
		}
		decoded, _, err := transaction.UnpackPayload(req.Branches[0].ForwardInput, stringCodec{}, "v1", 0)
		if err != nil || decoded.(string) != "original" {
			t.Fatalf("retry reread mutable business payload: %v, %v", decoded, err)
		}
		return &transaction.TransactionRecord{TransactionID: "tx-1", Status: transaction.StatusTrying}, true, nil
	}
	port.get = func(_ context.Context, lookup transaction.Lookup) (*transaction.TransactionRecord, error) {
		if !reflect.DeepEqual(lookup, transaction.Lookup{Scope: request.Scope, RequestID: request.RequestID}) {
			t.Fatalf("lost request lookup identity: %#v", lookup)
		}
		return &transaction.TransactionRecord{TransactionID: "tx-1"}, nil
	}
	cli, err := client.New(port, client.Config{RetryBackoff: time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	record, deduplicated, err := cli.SubmitTCC(context.Background(), request)
	if err != nil || !deduplicated || record.TransactionID != "tx-1" || attempts != 2 {
		t.Fatalf("port submission: %v, %v, %v; attempts=%d", record, deduplicated, err, attempts)
	}
	if _, err := cli.GetByRequestID(context.Background(), request.Scope, request.RequestID); err != nil {
		t.Fatal(err)
	}
	port.get = func(context.Context, transaction.Lookup) (*transaction.TransactionRecord, error) {
		return record, nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
	defer cancel()
	last, err := cli.Wait(ctx, "tx-1", time.Millisecond)
	if !errors.Is(err, context.DeadlineExceeded) || last != record || port.cancel != 0 {
		t.Fatalf("wait must retain latest view without cancelling: %v, %v, cancel=%d", last, err, port.cancel)
	}
	payload.Value[0] ^= 1
	port.submit = func(context.Context, *transaction.Submission) (*transaction.TransactionRecord, bool, error) {
		attempts++
		return nil, false, transaction.ErrRequestConflict
	}
	attempts = 0
	if _, _, err := cli.SubmitSaga(context.Background(), request); !errors.Is(err, transaction.ErrRequestConflict) || attempts != 1 {
		t.Fatalf("definite conflict must not retry: %v, attempts=%d", err, attempts)
	}
}

type stringCodec struct{}

func (stringCodec) TypeID() string                   { return "test/string" }
func (stringCodec) Encode(value any) ([]byte, error) { return json.Marshal(value.(string)) }
func (stringCodec) Decode(data []byte) (any, error) {
	var value string
	if err := json.Unmarshal(data, &value); err != nil {
		return nil, err
	}
	return value, nil
}
