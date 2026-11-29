from sqlalchemy import (
    JSON, BigInteger, Boolean, Column, ForeignKey, Index, Integer, MetaData, String, Table, Text,
)


metadata = MetaData()
users = Table(
    "users", metadata,
    Column("email", String(160), primary_key=True),
    Column("role", String(16), nullable=False),
    Column("password_hash", String(256), nullable=False),
)
inputs = Table(
    "input_batches", metadata,
    Column("id", String(36), primary_key=True),
    Column("label", String(100), nullable=False),
    Column("owner", String(160), ForeignKey("users.email"), nullable=False),
    Column("checksum", String(64), nullable=False),
    Column("payload", JSON, nullable=False),
    Column("is_demo", Boolean, nullable=False),
    Column("created_at_ms", BigInteger, nullable=False),
)
index_sets = Table(
    "index_sets", metadata,
    Column("id", String(36), primary_key=True),
    Column("input_id", String(36), ForeignKey("input_batches.id"), nullable=False),
    Column("generation", Integer, nullable=False),
    Column("score_checksum", String(64), nullable=False),
    Column("clip_count", Integer, nullable=False),
    Column("status", String(16), nullable=False),
    Column("build_attempts", Integer, nullable=False, server_default="0"),
    Column("built_rows", Integer, nullable=False, server_default="0"),
    # verify_stage: 0 行数与三项分值逐条核对，1/2/3 三个有序索引按游标扫描核对
    Column("verify_stage", Integer, nullable=False, server_default="0"),
    Column("verify_cursor", String(24)),
    Column("verify_position", Integer, nullable=False, server_default="0"),
    Column("build_claim", String(36)),
    Column("build_lease_ms", BigInteger),
    Column("created_by", String(160), ForeignKey("users.email"), nullable=False),
    Column("created_at_ms", BigInteger, nullable=False),
    Column("promoted_at_ms", BigInteger),
    Column("dropped_at_ms", BigInteger),
    Column("error", Text),
    Index("index_sets_input_generation", "input_id", "generation", unique=True),
    Index("index_sets_status", "input_id", "status"),
)
clip_scores = Table(
    "clip_scores", metadata,
    Column("set_id", String(36), ForeignKey("index_sets.id"), primary_key=True),
    Column("code", String(24), primary_key=True),
    Column("timing", Integer, nullable=False),
    Column("cleanliness", Integer, nullable=False),
    Column("terminology", Integer, nullable=False),
    Index("rank_timing", "set_id", "timing", "code"),
    Index("rank_cleanliness", "set_id", "cleanliness", "code"),
    Index("rank_terminology", "set_id", "terminology", "code"),
)
runs = Table(
    "runs", metadata,
    Column("id", String(36), primary_key=True),
    Column("input_id", String(36), ForeignKey("input_batches.id"), nullable=False),
    Column("index_set_id", String(36), ForeignKey("index_sets.id")),
    Column("actor", String(160), ForeignKey("users.email"), nullable=False),
    Column("status", String(16), nullable=False),
    Column("created_at_ms", BigInteger, nullable=False),
    Column("finished_at_ms", BigInteger),
    Column("attempts", Integer, nullable=False),
    Column("claim", String(36)),
    Column("lease_at_ms", BigInteger),
    Column("error", Text),
    Index("runs_claim_order", "status", "created_at_ms"),
    Index("runs_index_set", "index_set_id"),
)
results = Table(
    "run_evidence", metadata,
    Column("run_id", String(36), ForeignKey("runs.id"), primary_key=True),
    Column("checksum", String(64), nullable=False),
    Column("evidence", JSON, nullable=False),
)
audits = Table(
    "audit_events", metadata,
    Column("id", String(36), primary_key=True),
    Column("actor", String(160), ForeignKey("users.email"), nullable=False),
    Column("action", String(24), nullable=False),
    Column("subject", String(36), nullable=False),
    Column("created_at_ms", BigInteger, nullable=False),
    Index("audit_created", "created_at_ms"),
)
