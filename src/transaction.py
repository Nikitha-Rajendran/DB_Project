"""
Description:
    Defines the Transaction state.

Inputs:
    Transaction identifier and logical start time.

Outputs:
    None directly.

Side Effects:
    Stores read history, tentative writes, target sites, transaction status,
    and any pending operation.
"""

from dataclasses import dataclass, field
from typing import Any


@dataclass
class Transaction:
    transaction_id: str
    start_time: int

    status: str = "ACTIVE"

    # variable_id -> information about the successful read
    reads: dict[int, Any] = field(default_factory=dict)

    # variable_id -> tentative value
    tentative_writes: dict[int, int] = field(default_factory=dict)

    # variable_id -> exact sites targeted when the write executed
    write_sites: dict[int, list[int]] = field(default_factory=dict)

    write_times: dict[int, int] = field(default_factory=dict)

    # operation currently waiting, if any
    pending_operation: Any = None
    queued_operations: list[dict] = field(default_factory=list)

    last_wait_signature: object = None
    write_history: list[dict] = field(default_factory=list)

    def record_read(
        self,
        variable_id: int,
        value: int,
        source_site: int,
        commit_time: int,
        writer_transaction_id: str | None
    ) -> None:
        """
        Records a successful committed read.
        """
        self.reads[variable_id] = {
            "value": value,
            "source_site": source_site,
            "commit_time": commit_time,
            "writer_transaction_id": writer_transaction_id
        }


    def record_write(
        self,
        variable_id: int,
        value: int,
        target_sites: list[int],
        write_time: int
    ) -> None:
        """
        Records a tentative write, its exact target sites, and execution time.
        """
        self.write_history.append(
            {
                "variable_id": variable_id,
                "value": value,
                "target_sites": list(target_sites),
                "write_time": write_time
            }
        )
        self.tentative_writes[variable_id] = value
        self.write_sites[variable_id] = list(target_sites)
        self.write_times[variable_id] = write_time


    def get_own_write(self, variable_id: int) -> int | None:
        """
        Returns this transaction's tentative value for the variable, if present.
        """
        return self.tentative_writes.get(variable_id)