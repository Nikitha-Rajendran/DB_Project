"""
Description:
    Defines the TransactionManager, the central coordinator for the project.

Inputs:
    Transaction and site commands from the input stream.

Outputs:
    Read results, waits, commit/abort results, and dump output.

Side Effects:
    Maintains logical time, transaction state, site state, and later the
    serialization graph.
"""
import re
import sys
from src.data_manager import DataManager
from src.transaction import Transaction
from src.serialization_graph import SerializationGraph


class TransactionManager:
    """
    Central coordinator for all transactions and sites.
    """

    def __init__(self):
        """
        Purpose:
            Initializes the central transaction manager.

        Inputs:
            None beyond the current instance.

        Outputs:
            None.

        Side Effects:
            Initializes logical time, ten database sites, transaction
            storage, committed transaction history, the serialization
            graph, and the waiting queue.
        """
        self.current_time = 0

        self.sites = {
            site_id: DataManager(site_id)
            for site_id in range(1, 11)
        }

        self.transactions: dict[str, Transaction] = {}
        self.committed_transactions: list[dict] = []
        self.serialization_graph = SerializationGraph()
        self.wait_queue = []

    def begin(self, transaction_id: str) -> None:
        """
        Purpose:
            Starts a transaction using the current logical time
            as its snapshot start time.

        Inputs:
            transaction_id: Unique identifier of the transaction.

        Outputs:
            None.

        Side Effects:
            Creates a Transaction instance and adds its node to
            the serialization graph. Duplicate transaction identifiers
            are ignored.
        """

        if transaction_id in self.transactions:
            return

        self.transactions[transaction_id] = Transaction(
            transaction_id=transaction_id,
            start_time=self.current_time
        )

        self.serialization_graph.add_transaction(transaction_id)

    def process_line(self, line: str) -> None:
        """
        Purpose:
            Parses and processes a single input line.

        Inputs:
            line: Raw input line containing a command or comment.

        Outputs:
            None.

        Side Effects:
            Advances logical time, removes inline comments, dispatches
            commands, queues blocked operations, and retries waiting
            transactions after nonempty commands. Invalid input is
            reported to standard error.
        """
        self.current_time += 1

        line = line.split("//", 1)[0].strip()

        if not line:
            return

        try:
            match = re.fullmatch(
                r"begin\s*\(\s*(T[1-9]\d*)\s*\)",
                line
            )

            if match:
                transaction_id = match.group(1)
                self.begin(transaction_id)
                return

            
            match = re.fullmatch(
                r"R\s*\(\s*(T[1-9]\d*)\s*,\s*x([1-9]|1\d|20)\s*\)",
                line
            )

            if match:
                transaction_id = match.group(1)
                variable_id = int(match.group(2))

                if self._queue_if_blocked(
                    transaction_id,
                    {
                        "type": "READ",
                        "variable_id": variable_id
                    }
                ):
                    return

                self.read(transaction_id, variable_id)
                return

            match = re.fullmatch(
                r"W\s*\(\s*(T[1-9]\d*)\s*,\s*x([1-9]|1\d|20)\s*,\s*([+-]?\d+)\s*\)",
                line
            )

            if match:
                transaction_id = match.group(1)
                variable_id = int(match.group(2))
                value = int(match.group(3))

                if self._queue_if_blocked(
                    transaction_id,
                    {
                        "type": "WRITE",
                        "variable_id": variable_id,
                        "value": value
                    }
                ):
                    return

                self.write(
                    transaction_id,
                    variable_id,
                    value
                )
                return

            match = re.fullmatch(
                r"fail\s*\(\s*(10|[1-9])\s*\)",
                line
            )

            if match:
                site_id = int(match.group(1))
                self.fail(site_id)
                return

            match = re.fullmatch(
                r"recover\s*\(\s*(10|[1-9])\s*\)",
                line
            )

            if match:
                site_id = int(match.group(1))
                self.recover(site_id)
                return

            match = re.fullmatch(
                r"end\s*\(\s*(T[1-9]\d*)\s*\)",
                line
            )

            if match:
                transaction_id = match.group(1)

                if self._queue_if_blocked(
                    transaction_id,
                    {
                        "type": "END"
                    }
                ):
                    return

                self.end(transaction_id)
                return

            match = re.fullmatch(
                r"dump\s*\(\s*\)",
                line
            )

            if match:
                self.dump()
                return

            print(f"Invalid input: {line}", file=sys.stderr)
            return

        finally:
            self.retry_waiting()     

    def read(self, transaction_id: str, variable_id: int) -> None:
        """
        Purpose:
            Executes a snapshot read for an active transaction.

        Inputs:
            transaction_id: Identifier of the reading transaction.
            variable_id: Integer identifier of the requested variable.

        Outputs:
            None.

        Side Effects:
            Prints the transaction's tentative value or a valid committed
            snapshot value. Records successful committed reads.
            Queues the operation if eligible sites are unavailable,
            or aborts the transaction if no valid snapshot exists.
            Reports unknown transactions to standard error.
        """
        if transaction_id not in self.transactions:
            print(
                f"Unknown transaction: {transaction_id}",
                file=sys.stderr
            )
            return

        if not self._is_active_transaction(transaction_id):
            return

        transaction = self.transactions[transaction_id]

        own_value = transaction.get_own_write(variable_id)

        if own_value is not None:
            print(f"x{variable_id}: {own_value}")
            transaction.last_wait_signature = None
            return

        for site_id in sorted(self.sites):
            site = self.sites[site_id]

            if not site.is_up:
                continue

            if not site.has_variable(variable_id):
                continue

            if not site.valid_read(variable_id, transaction.start_time):
                continue

            version = site.read_version(
                variable_id,
                transaction.start_time
            )

            transaction.record_read(
                variable_id=variable_id,
                value=version.value,
                source_site=site_id,
                commit_time=version.commit_time,
                writer_transaction_id=version.writer_transaction_id
            )

            print(f"x{variable_id}: {version.value}")
            transaction.last_wait_signature = None
            return

        eligible_sites = []

        for site_id in sorted(self.sites):
            site = self.sites[site_id]

            if not site.has_variable(variable_id):
                continue

            if site.valid_read(variable_id, transaction.start_time):
                eligible_sites.append(site_id)

        if eligible_sites:
            transaction.pending_operation = {
                "type": "READ",
                "variable_id": variable_id
            }

            if transaction_id not in self.wait_queue:
                self.wait_queue.append(transaction_id)

            wait_signature = (
                "READ",
                variable_id,
                tuple(eligible_sites)
            )

            sites_text = ",".join(
                str(site_id)
                for site_id in eligible_sites
            )

            if transaction.last_wait_signature != wait_signature:
                print(
                    f"wait {transaction_id} "
                    f"R(x{variable_id}) "
                    f"sites=[{sites_text}]"
                )

                transaction.last_wait_signature = wait_signature

            return

        self.abort(
            transaction_id,
            f"NO_VALID_SNAPSHOT variable=x{variable_id}"
        )

    def write(
        self,
        transaction_id: str,
        variable_id: int,
        value: int
    ) -> None:
        """
        Purpose:
            Records a tentative write targeting all currently available
            sites that store the variable.

        Inputs:
            transaction_id: Identifier of the writing transaction.
            variable_id: Integer identifier of the variable.
            value: Integer value to be written.

        Outputs:
            None.

        Side Effects:
            Updates tentative writes, target sites, and write history.
            Queues the operation if no copy is available.
            Prints write or wait information without modifying committed
            site values. Reports unknown transactions to standard error.
        """
        if transaction_id not in self.transactions:
            print(
                f"Unknown transaction: {transaction_id}",
                file=sys.stderr
            )
            return

        if not self._is_active_transaction(transaction_id):
            return

        transaction = self.transactions[transaction_id]

        target_sites = []

        for site_id in sorted(self.sites):
            site = self.sites[site_id]

            if not site.is_up:
                continue

            if not site.has_variable(variable_id):
                continue

            target_sites.append(site_id)

        # If no copy is currently available, the write must wait.
        if not target_sites:
            holder_sites = [
                site_id
                for site_id in sorted(self.sites)
                if self.sites[site_id].has_variable(variable_id)
            ]

            transaction.pending_operation = {
                "type": "WRITE",
                "variable_id": variable_id,
                "value": value
            }

            if transaction_id not in self.wait_queue:
                self.wait_queue.append(transaction_id)

            wait_signature = (
                "WRITE",
                variable_id,
                tuple(holder_sites)
            )

            if transaction.last_wait_signature != wait_signature:
                sites_text = ",".join(
                    str(site_id) for site_id in holder_sites
                )

                print(
                    f"wait {transaction_id} "
                    f"W(x{variable_id}) "
                    f"sites=[{sites_text}]"
                )

                transaction.last_wait_signature = wait_signature

            return

        transaction.record_write(
            variable_id=variable_id,
            value=value,
            target_sites=target_sites,
            write_time=self.current_time
        )

        transaction.last_wait_signature = None

        sites_text = ",".join(
            str(site_id) for site_id in target_sites
        )

        print(
            f"write {transaction_id} "
            f"x{variable_id}={value} "
            f"sites=[{sites_text}]"
        )

    def fail(self, site_id: int) -> None:
        """
        Purpose:
            Simulates the failure of a database site.

        Inputs:
            site_id: Identifier of the site to fail.

        Outputs:
            None.

        Side Effects:
            Marks the site unavailable and records the current logical
            time as its failure time if the site was previously up.
        """
        self.sites[site_id].mark_failed(self.current_time)

    def recover(self, site_id: int) -> None:
        """
        Purpose:
            Simulates the recovery of a failed database site.

        Inputs:
            site_id: Identifier of the site to recover.

        Outputs:
            None.

        Side Effects:
            Marks the site available and records its recovery time
            if it was previously down. Does not automatically refresh
            stale committed versions.
        """
        self.sites[site_id].mark_recovered(self.current_time)

    def retry_waiting(self) -> None:
        """
        Purpose:
            Retries blocked operations in request order and resumes
            queued operations when possible.

        Inputs:
            None beyond the current transaction manager instance.

        Outputs:
            None.

        Side Effects:
            Updates the waiting queue, pending operations, and queued
            operations. May execute reads, writes, commits, or aborts.
            Produces the corresponding operation output without
            advancing logical time.
        """

        waiting_now = list(self.wait_queue)

        for transaction_id in waiting_now:

            transaction = self.transactions.get(transaction_id)

            if transaction is None:
                if transaction_id in self.wait_queue:
                    self.wait_queue.remove(transaction_id)
                continue

            if transaction.status != "ACTIVE":
                if transaction_id in self.wait_queue:
                    self.wait_queue.remove(transaction_id)
                continue

            if transaction.pending_operation is None:
                if transaction_id in self.wait_queue:
                    self.wait_queue.remove(transaction_id)
                continue

            operation = transaction.pending_operation

            if transaction_id in self.wait_queue:
                self.wait_queue.remove(transaction_id)

            transaction.pending_operation = None

            if operation["type"] == "READ":
                self.read(
                    transaction_id,
                    operation["variable_id"]
                )

            elif operation["type"] == "WRITE":
                self.write(
                    transaction_id,
                    operation["variable_id"],
                    operation["value"]
                )

            # If still blocked, read()/write() has re-added it to wait_queue.
            if transaction.pending_operation is not None:
                continue

            while transaction.queued_operations:
                next_operation = transaction.queued_operations.pop(0)

                if next_operation["type"] == "READ":
                    self.read(
                        transaction_id,
                        next_operation["variable_id"]
                    )

                elif next_operation["type"] == "WRITE":
                    self.write(
                        transaction_id,
                        next_operation["variable_id"],
                        next_operation["value"]
                    )

                elif next_operation["type"] == "END":
                    self.end(transaction_id)

                if transaction.status != "ACTIVE":
                    break

                if transaction.pending_operation is not None:
                    break

    def abort(self, transaction_id: str, reason: str) -> None:
        """
        Purpose:
            Aborts a transaction and prevents its tentative writes
            from becoming committed.

        Inputs:
            transaction_id: Identifier of the transaction to abort.
            reason: Description of the abort condition.

        Outputs:
            None.

        Side Effects:
            Sets the transaction status to ABORTED, clears pending
            and queued operations, removes the transaction from the
            serialization graph, and prints the abort and its reason.
            Committed site values remain unchanged.
        """
        transaction = self.transactions[transaction_id]
        
        transaction.status = "ABORTED"
        transaction.pending_operation = None
        transaction.queued_operations.clear()

        self.serialization_graph.remove_transaction(transaction_id)

        print(f"{transaction_id} aborts")
        print(f"reason {transaction_id} {reason}")

    def _queue_if_blocked(
            self,
            transaction_id: str,
            operation: dict
        ) -> bool:
            """
            Purpose:
                Queues an operation when its transaction is blocked.

            Inputs:
                transaction_id: Identifier of the transaction.
                operation: Dictionary describing a read, write,
                    or end operation and its associated arguments.

            Outputs:
                True if the operation was queued; otherwise False.

            Side Effects:
                Appends the operation to the transaction's queued
                operations if a pending operation exists.
            """

            transaction = self.transactions.get(transaction_id)

            if transaction is None:
                return False

            if transaction.pending_operation is None:
                return False

            transaction.queued_operations.append(operation)
            return True

    def commit(self, transaction_id: str) -> None:
        """
        Purpose:
            Commits the transaction's tentative writes to their
            recorded target sites after successful validation.

        Inputs:
            transaction_id: Identifier of the transaction to commit.

        Outputs:
            None.

        Side Effects:
            Appends committed versions to the recorded target sites,
            updates committed transaction history, sets the transaction
            status to COMMITTED, clears its pending operation,
            and prints the commit result.
        """

        transaction = self.transactions[transaction_id]

        for variable_id, value in transaction.tentative_writes.items():
            target_sites = transaction.write_sites[variable_id]

            for site_id in target_sites:
                self.sites[site_id].add_version(
                    variable_id=variable_id,
                    value=value,
                    commit_time=self.current_time,
                    writer_transaction_id=transaction_id
                )

        self.committed_transactions.append(
            {
                "transaction_id": transaction_id,
                "commit_time": self.current_time,
                "written_variables": set(transaction.tentative_writes.keys())
            }
        )
        
        transaction.status = "COMMITTED"
        transaction.pending_operation = None

        print(f"{transaction_id} commits")

    def end(self, transaction_id: str) -> None:
        """
        Purpose:
            Determines whether an active transaction can commit
            by performing commit-time validation.

        Inputs:
            transaction_id: Identifier of the transaction to end.

        Outputs:
            None.

        Side Effects:
            Performs Available Copies, First Committer Wins, and SSI
            validation in that order. Adds candidate dependency edges
            and commits or aborts the transaction as appropriate.
            Reports unknown transactions to standard error.
        """
        if transaction_id not in self.transactions:
            print(
                f"Unknown transaction: {transaction_id}",
                file=sys.stderr
            )
            return

        if not self._is_active_transaction(transaction_id):
            return

        passed, failed_site = self.available_copies_check(transaction_id)

        if not passed:
            self.abort(
                transaction_id,
                f"WRITTEN_SITE_FAILED site={failed_site}"
            )
            return

        passed, variable_id, winner = self.first_committer_wins_check(
            transaction_id
        )

        if not passed:
            self.abort(
                transaction_id,
                f"FIRST_COMMITTER_WINS "
                f"variable=x{variable_id} "
                f"winner={winner}"
            )
            return

        self.build_candidate_edges(transaction_id)

        if not self.ssi_check(transaction_id):
            self.abort(
                transaction_id,
                "SSI_CYCLE"
            )
            return

        self.commit(transaction_id)

    def available_copies_check(self, transaction_id: str) -> tuple[bool, int | None]:
        """
        Purpose:
            Checks whether any site targeted by an executed write
            failed after that write and before commit validation.

        Inputs:
            transaction_id: Identifier of the transaction being validated.

        Outputs:
            (True, None) if validation succeeds.
            (False, site_id) if a written site failed during
            the relevant interval.

        Side Effects:
            None.
        """

        transaction = self.transactions[transaction_id]

        for write_record in transaction.write_history:
            write_time = write_record["write_time"]

            for site_id in write_record["target_sites"]:
                site = self.sites[site_id]

                for failure_time in site.failure_times:
                    if write_time < failure_time <= self.current_time:
                        return False, site_id

        return True, None

    def first_committer_wins_check(
        self,
        transaction_id: str
    ) -> tuple[bool, int | None, str | None]:
        """
        Purpose:
            Checks whether another transaction committed a write
            to a conflicting variable after this transaction began.

        Inputs:
            transaction_id: Identifier of the transaction being validated.

        Outputs:
            (True, None, None) if validation succeeds.
            (False, variable_id, winner_transaction_id) if a
            conflicting committed writer exists.

        Side Effects:
            None.
        """

        transaction = self.transactions[transaction_id]
        my_writes = set(transaction.tentative_writes.keys())

        for committed in self.committed_transactions:
            if committed["transaction_id"] == transaction_id:
                continue

            if committed["commit_time"] <= transaction.start_time:
                continue

            conflict = my_writes.intersection(
                committed["written_variables"]
            )

            if conflict:
                variable_id = min(conflict)

                return (
                    False,
                    variable_id,
                    committed["transaction_id"]
                )

        return True, None, None

    def ssi_check(self, transaction_id: str) -> bool:
        """
        Purpose:
            Determines whether the candidate transaction satisfies
            serializable snapshot isolation validation.

        Inputs:
            transaction_id: Identifier of the candidate transaction.

        Outputs:
            True if no qualifying SSI cycle involves the candidate;
            otherwise False.

        Side Effects:
            None.
        """
        return not self.serialization_graph.dangerous_cycle(transaction_id)

    def build_candidate_edges(self, transaction_id: str):
        """
        Purpose:
            Constructs rw, wr, and ww dependencies between the
            candidate transaction and previously committed transactions.

        Inputs:
            transaction_id: Identifier of the candidate transaction.

        Outputs:
            None.

        Side Effects:
            Adds dependency edges to the global serialization graph.
            Uses recorded read information and committed transaction
            history to identify dependencies. WW dependencies use
            the latest committed logical writer independently of
            physical replica version differences.
        """

        transaction = self.transactions[transaction_id]

        for variable_id in transaction.tentative_writes:

            # rw: another transaction read an older version
            for other_id, other_transaction in self.transactions.items():

                if other_id == transaction_id:
                    continue

                if other_transaction.status != "COMMITTED":
                    continue

                if variable_id not in other_transaction.reads:
                    continue

                read_info = other_transaction.reads[variable_id]

                if read_info["commit_time"] < self.current_time:
                    self.serialization_graph.add_edge(
                        other_id,
                        transaction_id,
                        "rw"
                    )

            # ww: previous committed writer -> candidate
            for committed in reversed(self.committed_transactions):
                if variable_id in committed["written_variables"]:
                    self.serialization_graph.add_edge(
                        committed["transaction_id"],
                        transaction_id,
                        "ww"
                    )
                    break

        for variable_id, read_info in transaction.reads.items():

            # wr: candidate read a version written by a committed transaction
            writer_transaction_id = read_info["writer_transaction_id"]

            if writer_transaction_id is not None:
                self.serialization_graph.add_edge(
                    writer_transaction_id,
                    transaction_id,
                    "wr"
                )

            for other_id, other_transaction in self.transactions.items():
                    if other_id == transaction_id:
                        continue

                    if other_transaction.status != "COMMITTED":
                        continue

                    if variable_id not in other_transaction.tentative_writes:
                        continue

                    other_commit_time = None

                    for committed in self.committed_transactions:
                        if committed["transaction_id"] == other_id:
                            other_commit_time = committed["commit_time"]
                            break

                    if other_commit_time is None:
                        continue

                    if other_commit_time > read_info["commit_time"]:
                        self.serialization_graph.add_edge(
                            transaction_id,
                            other_id,
                            "rw"
                        )

    def dump(self) -> None:
        """
        Purpose:
            Displays the latest committed value of every variable
            stored at each database site.

        Inputs:
            None beyond the current transaction manager instance.

        Outputs:
            None.

        Side Effects:
            Prints committed values in ascending site and variable
            identifier order, including unavailable sites.
            Does not display tentative writes or modify database state.
        """
        for site_id in sorted(self.sites):
            site = self.sites[site_id]

            values = []

            for variable_id in sorted(site.versions):
                latest_version = site.versions[variable_id][-1]

                values.append(
                    f"x{variable_id}: {latest_version.value}"
                )

            values_text = ", ".join(values)

            print(
                f"site {site_id} - {values_text}"
            )

    def _is_active_transaction(self, transaction_id: str) -> bool:
        """
        Purpose:
            Checks whether the specified transaction exists
            and is currently active.

        Inputs:
            transaction_id: Identifier of the transaction.

        Outputs:
            True if the transaction exists and has ACTIVE status;
            otherwise False.

        Side Effects:
            None.
        """
        transaction = self.transactions.get(transaction_id)

        if transaction is None:
            return False

        return transaction.status == "ACTIVE"