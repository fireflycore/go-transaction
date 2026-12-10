package transaction_test

import (
	"errors"
	"testing"

	transaction "github.com/fireflycore/go-transaction"
)

type payloadCodec struct {
	typeID      string
	encoded     []byte
	decoded     int
	decodeError error
}

func (c *payloadCodec) TypeID() string { return c.typeID }
func (c *payloadCodec) Encode(any) ([]byte, error) {
	return c.encoded, nil
}
func (c *payloadCodec) Decode(data []byte) (any, error) {
	c.decoded++
	value := string(data)
	if len(data) > 0 {
		data[0] ^= 1
	}
	return value, c.decodeError
}

func TestBusinessCodecValidatesEnvelopeBeforeDecodeAndOwnsSnapshots(t *testing.T) {
	codec := &payloadCodec{typeID: "order/reserve", encoded: []byte("command")}
	payload, err := transaction.PackPayload("business value", codec, "v2", 0)
	if err != nil {
		t.Fatal(err)
	}
	codec.encoded[0] ^= 1
	value, digest, err := transaction.UnpackPayload(payload, codec, "v2", 0)
	if err != nil || value != "command" || digest != payload.SHA256Digest || string(payload.Value) != "command" {
		t.Fatalf("codec shares payload storage or lost value: %v, %s, %v", value, digest, err)
	}
	for _, scenario := range []struct {
		name   string
		change func(*transaction.PayloadEnvelope)
		want   error
	}{
		{"unregistered type", func(p *transaction.PayloadEnvelope) { p.TypeID = "other/type" }, transaction.ErrUnregisteredPayloadType},
		{"unregistered version", func(p *transaction.PayloadEnvelope) { p.SchemaVersion = "v3" }, transaction.ErrUnregisteredPayloadType},
		{"corrupt digest", func(p *transaction.PayloadEnvelope) { p.SHA256Digest = "invalid" }, transaction.ErrPayloadDigestMismatch},
		{"incorrect declared size", func(p *transaction.PayloadEnvelope) { p.SizeBytes++ }, transaction.ErrInvalidArgument},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			invalid := *payload
			scenario.change(&invalid)
			before := codec.decoded
			if _, _, err := transaction.UnpackPayload(&invalid, codec, "v2", 0); !errors.Is(err, scenario.want) || codec.decoded != before {
				t.Fatalf("invalid input reached business decoder: err=%v, decoded=%d", err, codec.decoded-before)
			}
		})
	}
	codec.decodeError = errors.New("malformed command")
	if _, _, err := transaction.UnpackPayload(payload, codec, "v2", 0); !errors.Is(err, transaction.ErrInvalidArgument) {
		t.Fatalf("decode failure accepted as a value: %v", err)
	}
	if _, err := transaction.PackPayload("command", codec, "v2", 1); !errors.Is(err, transaction.ErrPayloadSizeExceeded) {
		t.Fatalf("oversized encoded value accepted: %v", err)
	}
}
