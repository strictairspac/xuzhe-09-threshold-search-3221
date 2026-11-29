from sqlalchemy import Connection, text

from .inputs import DIMENSIONS

DDL = """CREATE TEMPORARY TABLE dub_clip_scores (
    code VARBINARY(24) PRIMARY KEY,
    timing TINYINT UNSIGNED NOT NULL,
    cleanliness TINYINT UNSIGNED NOT NULL,
    terminology TINYINT UNSIGNED NOT NULL,
    INDEX rank_timing (timing DESC, code ASC),
    INDEX rank_cleanliness (cleanliness DESC, code ASC),
    INDEX rank_terminology (terminology DESC, code ASC)
) ENGINE=InnoDB"""

DROP = text("DROP TEMPORARY TABLE IF EXISTS dub_clip_scores")

SQL_SURVEY = text("""
    SELECT code, timing, cleanliness, terminology,
        timing * :timing + cleanliness * :cleanliness + terminology * :terminology AS total
    FROM dub_clip_scores ORDER BY total DESC, code ASC LIMIT :limit
""")


class ClipIndexes:
    def __init__(self, connection: Connection, clips):
        self.connection = connection
        self.connection.execute(text(DDL))
        self.connection.execute(text("""
            INSERT INTO dub_clip_scores VALUES (:code, :timing, :cleanliness, :terminology)
        """), [clip.model_dump() | {"code": clip.code.encode("ascii")} for clip in clips])

    def next_item(self, dimension: str, cursor: tuple[int, bytes] | None) -> tuple[int, bytes]:
        if dimension not in DIMENSIONS:
            raise ValueError("unknown score dimension")
        where = ""
        parameters = {}
        if cursor is not None:
            where = f"WHERE {dimension} < :score OR ({dimension} = :score AND code > :code)"
            parameters = {"score": cursor[0], "code": cursor[1]}
        row = self.connection.execute(text(
            f"SELECT {dimension}, code FROM dub_clip_scores FORCE INDEX (rank_{dimension}) "
            f"{where} ORDER BY {dimension} DESC, code ASC LIMIT 1"
        ), parameters).one()
        return int(row[0]), bytes(row[1])

    def by_code(self, code: bytes) -> dict:
        row = self.connection.execute(text(
            "SELECT timing, cleanliness, terminology FROM dub_clip_scores WHERE code=:code"
        ), {"code": code}).mappings().one()
        return {dimension: int(row[dimension]) for dimension in DIMENSIONS}

    def reference_result(self, weights, limit):
        rows = self.connection.execute(SQL_SURVEY, weights | {"limit": limit}).mappings()
        return [{
            "code": bytes(row["code"]).decode("ascii"),
            "scores": {dimension: int(row[dimension]) for dimension in DIMENSIONS},
            "total": int(row["total"]),
        } for row in rows]
