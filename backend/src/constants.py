from enum import StrEnum


class Role(StrEnum):
    ADMIN = "admin"
    OPERATOR = "operator"
    VIEWER = "viewer"


class Status(StrEnum):
    QUEUED = "queued"
    RUNNING = "running"
    SUCCEEDED = "succeeded"
    FAILED = "failed"


class IndexStatus(StrEnum):
    BUILDING = "building"
    ACTIVE = "active"
    RETIRED = "retired"
    DROPPED = "dropped"
    FAILED = "failed"


class Action(StrEnum):
    NEW_INPUT = "input.created"
    QUEUE = "run.queued"
    COMPLETE = "run.finished"
    INDEX_BUILD = "index.build"
    INDEX_PROMOTE = "index.promote"
    INDEX_REBUILD = "index.rebuild"
    INDEX_DROP = "index.drop"


WRITERS = frozenset({Role.ADMIN, Role.OPERATOR})
LEASE_MS = 60_000
MAX_ATTEMPTS = 3

# 每个事务写入 / 核对的片段行数，小步落库以支持中断恢复
BUILD_CHUNK = 25
# 同一输入批次连续重建失败的上限
MAX_BUILD_ATTEMPTS = 3
