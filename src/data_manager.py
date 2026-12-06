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
        self.site_id = site_id
        self.is_up = True

        self.failure_times: list[int] = []
        self.recovery_times: list[int] = []

        # variable_id -> list of committed Version objects
        self.versions: dict[int, list[Version]] = {}

        self._initialize_variables()

    def _initialize_variables(self) -> None:
        """
        Creates the variables stored at this site.

        Every initial value is committed at logical time 0.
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
        Returns True if the variable is stored at this site.

        Even variables are replicated at every site.
        Odd variables occur only at site:
            1 + (variable_id mod 10)
        """

        if variable_id % 2 == 0:
            return True

        assigned_site = 1 + (variable_id % 10)

        return self.site_id == assigned_site

    def has_variable(self, variable_id: int) -> bool:
        """
        Returns True if this site stores the variable.
        """
        return variable_id in self.versions


    def read_version(self, variable_id: int, start_time: int) -> Version | None:
        """
        Returns the newest committed version visible at start_time.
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
        Appends a new committed version for the variable at this site.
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
        Marks this site as failed and records the failure time.
        Repeated failure of an already-down site has no effect.
        """
        if not self.is_up:
            return

        self.is_up = False
        self.failure_times.append(current_time)


    def mark_recovered(self, current_time: int) -> None:
        """
        Marks this site as recovered and records the recovery time.
        Repeated recovery of an already-up site has no effect.
        """
        if self.is_up:
            return

        self.is_up = True
        self.recovery_times.append(current_time)


    def valid_read(self, variable_id: int, start_time: int) -> bool:
        """
        Returns True if this site contains a committed version that is valid
        for a transaction that began at start_time.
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
            