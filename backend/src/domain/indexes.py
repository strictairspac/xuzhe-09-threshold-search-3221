from sqlalchemy import Connection, text

from .inputs import DIMENSIONS


class ClipIndexes:
    """绑定某一索引集的共享只读访问。

    三个复合索引存放在持久表 clip_scores 中，按 set_id 隔离；
    同一次重建周期内的所有联检复用同一套索引，不再各自建临时表。
    """

    def __init__(self, connection: Connection, set_id: str):
        self.connection = connection
        self.set_id = set_id

    def next_item(self, dimension: str, cursor: tuple[int, str] | None) -> tuple[int, str]:
        if dimension not in DIMENSIONS:
            raise ValueError("unknown score dimension")
        where = "set_id = :set_id"
        parameters = {"set_id": self.set_id}
        if cursor is not None:
            where += f" AND ({dimension} < :score OR ({dimension} = :score AND code > :code))"
            parameters.update({"score": cursor[0], "code": cursor[1]})
        row = self.connection.execute(text(
            f"SELECT {dimension}, code FROM clip_scores FORCE INDEX (rank_{dimension}) "
            f"WHERE {where} ORDER BY {dimension} DESC, code ASC LIMIT 1"
        ), parameters).one()
        return int(row[0]), str(row[1])

    def by_code(self, code: str) -> dict:
        row = self.connection.execute(text(
            "SELECT timing, cleanliness, terminology FROM clip_scores "
            "WHERE set_id=:set_id AND code=:code"
        ), {"set_id": self.set_id, "code": code}).mappings().one()
        return {dimension: int(row[dimension]) for dimension in DIMENSIONS}

    def reference_result(self, weights, limit):
        rows = self.connection.execute(text("""
            SELECT code, timing, cleanliness, terminology,
                timing * :timing + cleanliness * :cleanliness + terminology * :terminology AS total
            FROM clip_scores WHERE set_id = :set_id
            ORDER BY total DESC, code ASC LIMIT :limit
        """), weights | {"set_id": self.set_id, "limit": limit}).mappings()
        return [{
            "code": str(row["code"]),
            "scores": {dimension: int(row[dimension]) for dimension in DIMENSIONS},
            "total": int(row["total"]),
        } for row in rows]
