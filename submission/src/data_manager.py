"""
Description:
    Defines the DataManager. Each DataManager represents one database site and stores
    the committed version history of the variables located at that site.

Inputs:
    Site identifier from 1 through 10.

Outputs:
    None directly.

Side Effects:
    Initializes the site's local committed data and maintains site state.
"""

from dataclasses import dataclass


@dataclass
class Version:
    """
    Represents one committed version of a variable.
    """

    value: int
    commit_time: int
    writer_transaction_id: str | None = None


class DataManager:
    """
    Represents one physical database site.
    """

    def __init__(self, site_id: int):
        """
        Purpose:
            Initializes a database site and its committed variable versions.

        Inputs:
            site_id: Unique site identifier from 1 through 10.

        Outputs:
            None.

        Side Effects:
            Initializes site availability, failure and recovery histories,
            and committed variable storage.
        """
        self.site_id = site_id
        self.is_up = True

        self.failure_times: list[int] = []
        self.recovery_times: list[int] = []

        # variable_id -> list of committed Version objects
        self.versions: dict[int, list[Version]] = {}

        self._initialize_variables()

    def _initialize_variables(self) -> None:
        """
        Purpose:
            Initializes variables assigned to this site.

        Inputs:
            None beyond the current DataManager instance.

        Outputs:
            None.

        Side Effects:
            Populates the versions dictionary with initial committed
            values of 10 times the variable identifier at logical time 0.
        """

        for variable_id in range(1, 21):

            if self._belongs_at_site(variable_id):
                initial_value = variable_id * 10

                self.versions[variable_id] = [
                    Version(
                        value=initial_value,
                        commit_time=0
                    )
                ]

    def _belongs_at_site(self, variable_id: int) -> bool:
        """
        Purpose:
            Determines whether a variable belongs at this site.
            Even variables are replicated at every site.
            Odd variables belong at site 1 + (variable_id % 10).

        Inputs:
            variable_id: Integer identifier of the variable.

        Outputs:
            True if the variable belongs at this site; otherwise False.

        Side Effects:
            None.
        """

        if variable_id % 2 == 0:
            return True

        assigned_site = 1 + (variable_id % 10)

        return self.site_id == assigned_site

    def has_variable(self, variable_id: int) -> bool:
        """
        Purpose:
            Checks whether this site stores the specified variable.

        Inputs:
            variable_id: Integer identifier of the variable.

        Outputs:
            True if the variable exists at this site; otherwise False.

        Side Effects:
            None.
        """
        return variable_id in self.versions


    def read_version(self, variable_id: int, start_time: int) -> Version | None:
        """
        Purpose:
            Finds the newest committed version visible at the specified
            snapshot time.

        Inputs:
            variable_id: Integer identifier of the variable.
            start_time: Logical snapshot start time.

        Outputs:
            The newest Version whose commit time is at or before
            start_time, or None if no such version exists.

        Side Effects:
            None.
        """
        if not self.has_variable(variable_id):
            return None

        history = self.versions[variable_id]

        for version in reversed(history):
            if version.commit_time <= start_time:
                return version

        return None


    def add_version(
        self,
        variable_id: int,
        value: int,
        commit_time: int,
        writer_transaction_id: str
    ) -> None:
        """
        Purpose:
            Stores a new committed version of a variable at this site.

        Inputs:
            variable_id: Integer identifier of the variable.
            value: Newly committed integer value.
            commit_time: Logical time of the commit.
            writer_transaction_id: Identifier of the committing transaction.

        Outputs:
            None.

        Side Effects:
            Appends a Version to the variable's committed history
            if the variable is stored at this site.
        """

        if not self.has_variable(variable_id):
            return

        self.versions[variable_id].append(
            Version(
                value=value,
                commit_time=commit_time,
                writer_transaction_id=writer_transaction_id
            )
        )

    def mark_failed(self, current_time: int) -> None:
        """
        Purpose:
            Marks an available site as failed.

        Inputs:
            current_time: Logical time of the failure event.

        Outputs:
            None.

        Side Effects:
            Sets is_up to False and records the failure time.
            Repeated failure of an already-down site has no effect.
        """
        if not self.is_up:
            return

        self.is_up = False
        self.failure_times.append(current_time)


    def mark_recovered(self, current_time: int) -> None:
        """
        Purpose:
            Marks a failed site as recovered.

        Inputs:
            current_time: Logical time of the recovery event.

        Outputs:
            None.

        Side Effects:
            Sets is_up to True and records the recovery time.
            Repeated recovery of an already-up site has no effect.
            Does not automatically update committed variable versions.
        """
        if self.is_up:
            return

        self.is_up = True
        self.recovery_times.append(current_time)


    def valid_read(self, variable_id: int, start_time: int) -> bool:
        """
        Purpose:
            Determines whether a locally stored committed version is
            valid for the specified snapshot.

        Inputs:
            variable_id: Integer identifier of the variable.
            start_time: Logical start time of the transaction.

        Outputs:
            True if a valid snapshot version exists; otherwise False.

        Side Effects:
            None.
        """

        version = self.read_version(variable_id, start_time)

        if version is None:
            return False

        # Odd variables are unreplicated.
        # Their designated site may serve them immediately after recovery.
        if variable_id % 2 == 1:
            return True

        # Replicated variables require the site to have remained continuously
        # up from the chosen version's commit until the transaction began.
        for failure_time in self.failure_times:
            if version.commit_time < failure_time <= start_time:
                return False

        return True
            