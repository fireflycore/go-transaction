package transaction

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"strings"
)

// ComputePayloadDigest 计算规范载荷摘要：sha256(type_id + "\x00" + schema_version + "\x00" + raw_value)。
func ComputePayloadDigest(typeID, schemaVersion string, value []byte) string {
	h := sha256.New()
	h.Write([]byte(typeID))
	h.Write([]byte{0})
	h.Write([]byte(schemaVersion))
	h.Write([]byte{0})
	h.Write(value)
	return hex.EncodeToString(h.Sum(nil))
}

// PackPayload 使用业务提供的编解码接口生成包含类型、版本、大小与摘要的载荷快照。
func PackPayload(value any, codec PayloadCodec, schemaVersion string, maxBytes int) (*PayloadEnvelope, error) {
	if value == nil || codec == nil || strings.TrimSpace(codec.TypeID()) == "" {
		return nil, fmt.Errorf("%w: payload value, codec and type ID are required", ErrInvalidArgument)
	}
	schemaVersion = strings.TrimSpace(schemaVersion)
	if schemaVersion == "" {
		schemaVersion = DefaultSchemaVersion
	}
	if maxBytes <= 0 {
		maxBytes = DefaultMaxPayloadBytes
	}
	raw, err := codec.Encode(value)
	if err != nil {
		return nil, fmt.Errorf("%w: encode payload: %v", ErrInvalidArgument, err)
	}
	if len(raw) > maxBytes {
		return nil, fmt.Errorf("%w: payload size %d exceeds limit %d", ErrPayloadSizeExceeded, len(raw), maxBytes)
	}
	typeID := codec.TypeID()
	raw = append([]byte(nil), raw...)
	return &PayloadEnvelope{
		TypeID:        typeID,
		Value:         raw,
		SchemaVersion: schemaVersion,
		SizeBytes:     uint32(len(raw)),
		SHA256Digest:  ComputePayloadDigest(typeID, schemaVersion, raw),
	}, nil
}

// ValidatePayloadEnvelope 核验 PayloadEnvelope 的类型标识、版本、大小范围及 SHA-256 摘要完整性。
func ValidatePayloadEnvelope(env *PayloadEnvelope, expectedTypeID, expectedSchemaVersion string, maxBytes int) (string, error) {
	if env == nil {
		return "", fmt.Errorf("%w: missing payload envelope", ErrInvalidArgument)
	}
	if maxBytes <= 0 {
		maxBytes = DefaultMaxPayloadBytes
	}
	if strings.TrimSpace(env.TypeID) == "" {
		return "", fmt.Errorf("%w: empty payload type_id", ErrInvalidArgument)
	}
	if expectedTypeID != "" && env.TypeID != expectedTypeID {
		return "", fmt.Errorf("%w: got %q, expected %q", ErrUnregisteredPayloadType, env.TypeID, expectedTypeID)
	}
	schemaVer := strings.TrimSpace(env.SchemaVersion)
	if schemaVer == "" {
		return "", fmt.Errorf("%w: empty schema_version", ErrInvalidArgument)
	}
	if expectedSchemaVersion != "" && schemaVer != expectedSchemaVersion {
		return "", fmt.Errorf("%w: schema_version %q != expected %q", ErrUnregisteredPayloadType, schemaVer, expectedSchemaVersion)
	}
	rawLen := len(env.Value)
	if rawLen > maxBytes {
		return "", fmt.Errorf("%w: payload size %d exceeds limit %d", ErrPayloadSizeExceeded, rawLen, maxBytes)
	}
	if env.SizeBytes != 0 && int(env.SizeBytes) != rawLen {
		return "", fmt.Errorf("%w: declared size_bytes %d != actual %d", ErrInvalidArgument, env.SizeBytes, rawLen)
	}
	actualDigest := ComputePayloadDigest(env.TypeID, schemaVer, env.Value)
	if env.SHA256Digest != "" && !strings.EqualFold(env.SHA256Digest, actualDigest) {
		return "", fmt.Errorf("%w: digest mismatch", ErrPayloadDigestMismatch)
	}
	return actualDigest, nil
}

// UnpackPayload 先核验注册的类型、版本、大小和摘要，再交由业务编解码接口解码。
func UnpackPayload(env *PayloadEnvelope, codec PayloadCodec, expectedSchemaVersion string, maxBytes int) (any, string, error) {
	if codec == nil || strings.TrimSpace(codec.TypeID()) == "" {
		return nil, "", fmt.Errorf("%w: payload codec and type ID are required", ErrInvalidArgument)
	}
	digest, err := ValidatePayloadEnvelope(env, codec.TypeID(), expectedSchemaVersion, maxBytes)
	if err != nil {
		return nil, "", err
	}
	value, err := codec.Decode(append([]byte(nil), env.Value...))
	if err != nil {
		return nil, "", fmt.Errorf("%w: decode %s: %v", ErrInvalidArgument, codec.TypeID(), err)
	}
	return value, digest, nil
}
