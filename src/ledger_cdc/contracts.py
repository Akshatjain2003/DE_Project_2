"""Data contracts: the columns each source table promises, and what to do when it breaks them.

* A new, unknown column is recorded and ignored. The data we promised downstream is still right.
* A missing required column or a value of the wrong type stops the pipeline before it publishes.
  One bad row cannot be set aside here: leaving out half of a payment would make balances wrong.
"""

from dataclasses import dataclass
from functools import cache

import yaml
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from . import config


class ContractViolation(RuntimeError):
    """The source sent data that breaks a contract."""


@dataclass(frozen=True)
class Contract:
    table: str
    key: str
    columns: dict[str, dict]
    history: bool = False

    @property
    def names(self) -> list[str]:
        return list(self.columns)

    @property
    def ddl(self) -> str:
        return ", ".join(f"{name} {spec['type']}" for name, spec in self.columns.items())

    @property
    def public_columns(self) -> list[str]:
        """Columns that arrive as they are in the source, without hashing."""
        return [name for name, spec in self.columns.items() if not spec.get("pii")]


@cache
def load_contracts() -> dict[str, Contract]:
    contracts = {}
    for path in sorted(config.CONTRACTS_DIR.glob("*.yml")):
        contract = Contract(**yaml.safe_load(path.read_text()))
        contracts[contract.table] = contract
    return contracts


def check(events: DataFrame, contract: Contract) -> list[str]:
    """Raise if a required value is missing or has the wrong type. Returns columns not in the contract."""
    row = F.from_json("after", contract.ddl)
    problems = []
    for name, spec in contract.columns.items():
        bad = row[name].isNull()
        if not spec.get("required"):
            bad = bad & F.get_json_object("after", f"$.{name}").isNotNull()
        problems.append(F.count_if(bad).alias(name))
    result = (
        events.where("after IS NOT NULL")
        .agg(F.flatten(F.collect_set(F.json_object_keys("after"))).alias("_sent"), *problems)
        .first()
        .asDict()
    )
    sent = result.pop("_sent")
    broken = {name: n for name, n in result.items() if n}
    if broken:
        raise ContractViolation(f"{contract.table}: missing or mistyped values, rows per column: {broken}")
    return sorted(set(sent) - set(contract.names))
