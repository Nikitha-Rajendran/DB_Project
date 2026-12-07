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
        Purpose:
            Records a successful read of a committed variable version.

        Inputs:
            variable_id: Integer identifier of the variable.
            value: Committed value returned by the read.
            source_site: Identifier of the site serving the read.
            commit_time: Logical commit time of the version read.
            writer_transaction_id: Identifier of the transaction that
                committed the version, or None for an initial value.

        Outputs:
            None.

        Side Effects:
            Updates the transaction's reads dictionary with the value,
            source site, commit time, and writer information.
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
        Purpose:
            Records a tentative write and preserves its execution history.

        Inputs:
            variable_id: Integer identifier of the variable.
            value: Tentative integer value to be written.
            target_sites: List of available site identifiers targeted
                by the write.
            write_time: Logical time at which the write executes.

        Outputs:
            None.

        Side Effects:
            Appends the write to write_history and updates tentative_writes,
            write_sites, and write_times for the variable.
            Does not modify committed site values.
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
        Purpose:
            Retrieves the transaction's own tentative write for a variable.

        Inputs:
            variable_id: Integer identifier of the variable.

        Outputs:
            The latest tentative value written by this transaction,
            or None if the transaction has not written the variable.

        Side Effects:
            None.
        """
        return self.tentative_writes.get(variable_id)