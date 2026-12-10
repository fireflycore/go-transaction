-- Migration 0001: go-transaction Participant Local Arbitration Baseline
-- Tables: sys_tx_participant_branch
-- Notes:
--   1. Participant-only baseline: does NOT create coordinator tables or legacy tables.
--   2. All table names are schema-unqualified so callers/tests can target isolated search_path schemas.
--   3. PRIMARY KEY (transaction_id, participant_name, branch_id) anchors branch-level row arbitration.

CREATE TABLE sys_tx_participant_branch (
    transaction_id          TEXT        NOT NULL CHECK (btrim(transaction_id) <> ''),       -- 全局事务唯一标识
    participant_name        TEXT        NOT NULL CHECK (btrim(participant_name) <> ''),     -- 参与方逻辑处理器名称
    branch_id               TEXT        NOT NULL CHECK (btrim(branch_id) <> ''),            -- 事务内分支唯一标识
    participant_version     TEXT        NOT NULL CHECK (btrim(participant_version) <> ''),  -- 参与方处理器版本号
    mode                    TEXT        NOT NULL CHECK (mode IN ('SAGA', 'TCC')),           -- 事务模式（SAGA / TCC）
    empty_cleanup_recorded  BOOLEAN     NOT NULL DEFAULT FALSE,                             -- 是否已记录空补偿或空取消（阻断迟到正向）

    -- 正向阶段（SAGA_EXECUTE / TCC_TRY）持久化结果
    forward_status          TEXT        NOT NULL DEFAULT ''
                                        CHECK (forward_status IN ('', 'SUCCEEDED', 'REJECTED')), -- 正向阶段最终状态
    forward_input_digest    TEXT        NOT NULL DEFAULT '',                                -- 正向阶段入参 SHA-256 摘要
    forward_rejection_code  TEXT        NOT NULL DEFAULT '',                                -- 正向确定性拒绝码
    forward_rejection_msg   TEXT        NOT NULL DEFAULT '',                                -- 正向确定性拒绝说明
    forward_output_type_url TEXT        NOT NULL DEFAULT '',                                -- 正向输出 Any 的 TypeURL
    forward_output_schema   TEXT        NOT NULL DEFAULT '',                                -- 正向输出载荷版本号
    forward_output_bytes    BYTEA,                                                          -- 正向输出 protobuf 序列化字节
    forward_committed_at    TIMESTAMPTZ,                                                    -- 正向阶段本地提交时间

    -- 二阶段确认（TCC_CONFIRM）持久化结果
    confirm_status          TEXT        NOT NULL DEFAULT ''
                                        CHECK (confirm_status IN ('', 'SUCCEEDED', 'REJECTED')), -- 确认阶段最终状态
    confirm_input_digest    TEXT        NOT NULL DEFAULT '',                                -- 确认阶段入参 SHA-256 摘要
    confirm_rejection_code  TEXT        NOT NULL DEFAULT '',                                -- 确认阶段拒绝码
    confirm_rejection_msg   TEXT        NOT NULL DEFAULT '',                                -- 确认阶段拒绝说明
    confirm_output_type_url TEXT        NOT NULL DEFAULT '',                                -- 确认输出 Any 的 TypeURL
    confirm_output_schema   TEXT        NOT NULL DEFAULT '',                                -- 确认输出载荷版本号
    confirm_output_bytes    BYTEA,                                                          -- 确认输出 protobuf 序列化字节
    confirm_committed_at    TIMESTAMPTZ,                                                    -- 确认阶段本地提交时间

    -- 逆向清理（SAGA_COMPENSATE / TCC_CANCEL）持久化结果
    reverse_status          TEXT        NOT NULL DEFAULT ''
                                        CHECK (reverse_status IN ('', 'SUCCEEDED', 'REJECTED', 'EMPTY_CLEANUP')), -- 逆向阶段最终状态
    reverse_input_digest    TEXT        NOT NULL DEFAULT '',                                -- 逆向阶段入参 SHA-256 摘要
    reverse_rejection_code  TEXT        NOT NULL DEFAULT '',                                -- 逆向阶段拒绝码
    reverse_rejection_msg   TEXT        NOT NULL DEFAULT '',                                -- 逆向阶段拒绝说明
    reverse_output_type_url TEXT        NOT NULL DEFAULT '',                                -- 逆向输出 Any 的 TypeURL
    reverse_output_schema   TEXT        NOT NULL DEFAULT '',                                -- 逆向输出载荷版本号
    reverse_output_bytes    BYTEA,                                                          -- 逆向输出 protobuf 序列化字节
    reverse_committed_at    TIMESTAMPTZ,                                                    -- 逆向阶段本地提交时间

    created_at              TIMESTAMPTZ NOT NULL DEFAULT now(),                             -- 分支行创建时间
    updated_at              TIMESTAMPTZ NOT NULL DEFAULT now(),                             -- 分支行最近更新时间

    PRIMARY KEY (transaction_id, participant_name, branch_id),

    CONSTRAINT chk_tx_part_confirm_cancel_mutex
        CHECK (NOT (confirm_status = 'SUCCEEDED' AND reverse_status IN ('SUCCEEDED', 'EMPTY_CLEANUP'))),
    CONSTRAINT chk_tx_part_empty_cleanup_blocks_forward
        CHECK (NOT (empty_cleanup_recorded = TRUE AND forward_status <> ''))
);

CREATE INDEX idx_sys_tx_participant_branch_updated
    ON sys_tx_participant_branch (participant_name, updated_at DESC);
