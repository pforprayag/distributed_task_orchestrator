"""SQL Operator plugin for executing relational database queries."""

from typing import Any, Dict, Optional
from sqlalchemy import text
from taskflow.database.connection import AsyncSessionLocal
from taskflow.worker.operators.base import BaseOperator


class SqlOperator(BaseOperator):
    """Executes SQL queries and statements within TaskFlow."""

    def __init__(self, task_id: str, sql: str, parameters: Optional[Dict[str, Any]] = None, fetch: str = "none", **kwargs):
        super().__init__(task_id, **kwargs)
        self.sql = sql
        self.parameters = parameters or {}
        self.fetch = fetch  # "none", "one", "all"

    async def execute(self, context: Dict[str, Any]) -> Dict[str, Any]:
        rendered_sql = self.sql
        params = context.get("input_payload", {}).get("parameters", self.parameters)

        async with AsyncSessionLocal() as session:
            stmt = text(rendered_sql)
            res = await session.execute(stmt, params)

            output: Dict[str, Any] = {"rows_affected": res.rowcount if hasattr(res, "rowcount") else 0}

            if self.fetch == "one":
                row = res.first()
                output["result"] = dict(row._mapping) if row else None
            elif self.fetch == "all":
                rows = res.all()
                output["results"] = [dict(r._mapping) for r in rows]

            await session.commit()
            return output
