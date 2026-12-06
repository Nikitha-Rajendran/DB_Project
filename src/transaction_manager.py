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
        Starts a new transaction using the current logical time as its
        snapshot start time.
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
        Processes one input line.

        Every input line advances logical time by one.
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
                r"W\s*\(\s*(T[1-9]\d*)\s*,\s*x([1-9]|1\d|20)\s*,\s*(-?\d+)\s*\)",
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
        Executes a snapshot read for an active transaction.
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
        Records a tentative write at all currently available sites
        that store the variable.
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
        Fails a site at the current logical time.
        """
        self.sites[site_id].mark_failed(self.current_time)

    def recover(self, site_id: int) -> None:
        """
        Recovers a site at the current logical time.
        """
        self.sites[site_id].mark_recovered(self.current_time)

    def retry_waiting(self) -> None:
        """
        Retries pending operations in the order transactions became blocked.
        If a pending operation succeeds, queued operations resume in order.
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
        Aborts a transaction and clears any pending operation.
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
            Queues an operation if the transaction is currently blocked.

            Returns True if the operation was queued.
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
        Commits all tentative writes of the transaction to the exact
        target sites recorded when each write executed.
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
        Ends a transaction after commit-time validation.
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
        Checks whether any site written by the transaction failed after
        the write occurred and before commit.

        Returns:
            (True, None) if validation passes.
            (False, site_id) if validation fails.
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
        Checks whether another transaction committed a conflicting write
        after this transaction began.

        Returns:
            (True, None, None) if validation passes.
            (False, variable_id, winner_transaction_id) if it fails.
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
        Returns True if the candidate transaction may commit under SSI.
        """
        return not self.serialization_graph.dangerous_cycle(transaction_id)

    def build_candidate_edges(self, transaction_id: str):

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
            target_sites = transaction.write_sites[variable_id]

            if target_sites:
                previous_version = (
                    self.sites[target_sites[0]]
                    .versions[variable_id][-1]
                )

                if previous_version.writer_transaction_id is not None:
                    self.serialization_graph.add_edge(
                        previous_version.writer_transaction_id,
                        transaction_id,
                        "ww"
                    )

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
        transaction = self.transactions.get(transaction_id)

        if transaction is None:
            return False

        return transaction.status == "ACTIVE"