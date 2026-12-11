package entity

import "time"

// Branch 声明 sys_tx_participant_branch 的表结构、索引和约束。
type Branch struct {
	// TransactionId 为全局事务唯一标识（复合主键之一）。
	TransactionId string `gorm:"column:transaction_id;type:text;primaryKey;not null;check:sys_tx_participant_branch_transaction_id_check,btrim(transaction_id) <> ''"`
	// ParticipantName 为参与方逻辑处理器名称（复合主键之一）。
	ParticipantName string `gorm:"column:participant_name;type:text;primaryKey;not null;check:sys_tx_participant_branch_participant_name_check,btrim(participant_name) <> '';index:idx_sys_tx_participant_branch_updated,priority:1"`
	// BranchId 为事务内分支唯一标识（复合主键之一）。
	BranchId string `gorm:"column:branch_id;type:text;primaryKey;not null;check:sys_tx_participant_branch_branch_id_check,btrim(branch_id) <> ''"`
	// ParticipantVersion 为参与方处理器版本号。
	ParticipantVersion string `gorm:"column:participant_version;type:text;not null;check:sys_tx_participant_branch_participant_version_check,btrim(participant_version) <> ''"`
	// Mode 为事务模式字符串（SAGA / TCC）。
	Mode string `gorm:"column:mode;type:text;not null;check:sys_tx_participant_branch_mode_check,mode IN ('SAGA', 'TCC')"`
	// EmptyCleanupRecorded 为空补偿或空取消标记。
	EmptyCleanupRecorded bool `gorm:"column:empty_cleanup_recorded;type:boolean;not null;default:FALSE;check:chk_tx_part_empty_cleanup_blocks_forward,NOT (empty_cleanup_recorded = TRUE AND forward_status <> '')"`
	// ForwardStatus 为正向阶段已提交状态。
	ForwardStatus string `gorm:"column:forward_status;type:text;not null;default:'';check:sys_tx_participant_branch_forward_status_check,forward_status IN ('', 'SUCCEEDED', 'REJECTED')"`
	// ForwardInputDigest 为正向阶段入参 SHA-256 摘要。
	ForwardInputDigest string `gorm:"column:forward_input_digest;type:text;not null;default:''"`
	// ForwardRejectionCode 为正向确定性拒绝码。
	ForwardRejectionCode string `gorm:"column:forward_rejection_code;type:text;not null;default:''"`
	// ForwardRejectionMessage 为正向确定性拒绝说明。
	ForwardRejectionMessage string `gorm:"column:forward_rejection_msg;type:text;not null;default:''"`
	// ForwardOutputTypeId 为正向输出 载荷的稳定类型标识。
	ForwardOutputTypeId string `gorm:"column:forward_output_type_url;type:text;not null;default:''"`
	// ForwardOutputSchemaVersion 为正向输出载荷版本号。
	ForwardOutputSchemaVersion string `gorm:"column:forward_output_schema;type:text;not null;default:''"`
	// ForwardOutputBytes 为正向输出 已编码字节。
	ForwardOutputBytes []byte `gorm:"column:forward_output_bytes;type:bytea"`
	// ForwardCommittedAt 为正向阶段提交时间。
	ForwardCommittedAt *time.Time `gorm:"column:forward_committed_at;type:timestamptz"`
	// ConfirmStatus 为二阶段确认已提交状态。
	ConfirmStatus string `gorm:"column:confirm_status;type:text;not null;default:'';check:sys_tx_participant_branch_confirm_status_check,confirm_status IN ('', 'SUCCEEDED', 'REJECTED')"`
	// ConfirmInputDigest 为确认阶段入参 SHA-256 摘要。
	ConfirmInputDigest string `gorm:"column:confirm_input_digest;type:text;not null;default:''"`
	// ConfirmRejectionCode 为确认阶段拒绝码。
	ConfirmRejectionCode string `gorm:"column:confirm_rejection_code;type:text;not null;default:''"`
	// ConfirmRejectionMessage 为确认阶段拒绝说明。
	ConfirmRejectionMessage string `gorm:"column:confirm_rejection_msg;type:text;not null;default:''"`
	// ConfirmOutputTypeId 为确认输出 载荷的稳定类型标识。
	ConfirmOutputTypeId string `gorm:"column:confirm_output_type_url;type:text;not null;default:''"`
	// ConfirmOutputSchemaVersion 为确认输出载荷版本号。
	ConfirmOutputSchemaVersion string `gorm:"column:confirm_output_schema;type:text;not null;default:''"`
	// ConfirmOutputBytes 为确认输出 已编码字节。
	ConfirmOutputBytes []byte `gorm:"column:confirm_output_bytes;type:bytea"`
	// ConfirmCommittedAt 为确认阶段提交时间。
	ConfirmCommittedAt *time.Time `gorm:"column:confirm_committed_at;type:timestamptz;check:chk_tx_part_confirm_cancel_mutex,NOT (confirm_status = 'SUCCEEDED' AND reverse_status IN ('SUCCEEDED', 'EMPTY_CLEANUP'))"`
	// ReverseStatus 为逆向阶段已提交状态。
	ReverseStatus string `gorm:"column:reverse_status;type:text;not null;default:'';check:sys_tx_participant_branch_reverse_status_check,reverse_status IN ('', 'SUCCEEDED', 'REJECTED', 'EMPTY_CLEANUP')"`
	// ReverseInputDigest 为逆向阶段入参 SHA-256 摘要。
	ReverseInputDigest string `gorm:"column:reverse_input_digest;type:text;not null;default:''"`
	// ReverseRejectionCode 为逆向阶段拒绝码。
	ReverseRejectionCode string `gorm:"column:reverse_rejection_code;type:text;not null;default:''"`
	// ReverseRejectionMessage 为逆向阶段拒绝说明。
	ReverseRejectionMessage string `gorm:"column:reverse_rejection_msg;type:text;not null;default:''"`
	// ReverseOutputTypeId 为逆向输出 载荷的稳定类型标识。
	ReverseOutputTypeId string `gorm:"column:reverse_output_type_url;type:text;not null;default:''"`
	// ReverseOutputSchemaVersion 为逆向输出载荷版本号。
	ReverseOutputSchemaVersion string `gorm:"column:reverse_output_schema;type:text;not null;default:''"`
	// ReverseOutputBytes 为逆向输出 已编码字节。
	ReverseOutputBytes []byte `gorm:"column:reverse_output_bytes;type:bytea"`
	// ReverseCommittedAt 为逆向阶段提交时间。
	ReverseCommittedAt *time.Time `gorm:"column:reverse_committed_at;type:timestamptz"`
	// CreatedAt 为记录创建时间。
	CreatedAt time.Time `gorm:"column:created_at;type:timestamptz;not null;default:now()"`
	// UpdatedAt 为记录最近更新时间。
	UpdatedAt time.Time `gorm:"column:updated_at;type:timestamptz;not null;default:now();index:idx_sys_tx_participant_branch_updated,priority:2,sort:desc"`
}

func (Branch) TableName() string { return "sys_tx_participant_branch" }
