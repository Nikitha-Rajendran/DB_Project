"""
Description:
    Defines the serialization graph used for SSI validation.

Inputs:
    Transaction identifiers and dependency edges.

Outputs:
    Graph queries used during commit validation.

Side Effects:
    Stores directed transaction dependencies labeled rw, wr, or ww.
"""


class SerializationGraph:
    def __init__(self):
        # transaction_id -> list of outgoing edges
        self.edges: dict[str, list[tuple[str, str]]] = {}

    def add_transaction(self, transaction_id: str) -> None:
        """
        Adds a transaction node if it does not already exist.
        """
        if transaction_id not in self.edges:
            self.edges[transaction_id] = []

    def add_edge(
        self,
        source: str,
        destination: str,
        edge_type: str
    ) -> None:
        """
        Adds a directed dependency edge:
            source --edge_type--> destination
        """
        self.add_transaction(source)
        self.add_transaction(destination)

        edge = (destination, edge_type)

        if edge not in self.edges[source]:
            self.edges[source].append(edge)

    def remove_transaction(self, transaction_id: str) -> None:
        """
        Removes a transaction and all edges involving it.
        """
        self.edges.pop(transaction_id, None)

        for source in self.edges:
            self.edges[source] = [
                edge
                for edge in self.edges[source]
                if edge[0] != transaction_id
            ]

    def has_cycle(self) -> bool:
        """
        Returns True if the directed graph contains any cycle.
        """

        visited = set()
        recursion_stack = set()

        def dfs(node: str) -> bool:
            visited.add(node)
            recursion_stack.add(node)

            for destination, _edge_type in self.edges.get(node, []):
                if destination not in visited:
                    if dfs(destination):
                        return True

                elif destination in recursion_stack:
                    return True

            recursion_stack.remove(node)
            return False

        for node in self.edges:
            if node not in visited:
                if dfs(node):
                    return True

        return False


    def dangerous_cycle(self, candidate_transaction: str) -> bool:
        """
        Returns True if there is a cycle involving the candidate transaction
        that contains two consecutive rw edges.
        """

        def search(
            current: str,
            path_nodes: list[str],
            path_edge_types: list[str]
        ) -> bool:

            for destination, edge_type in self.edges.get(current, []):

                if destination == candidate_transaction:
                    cycle_edges = path_edge_types + [edge_type]

                    if len(cycle_edges) < 2:
                        continue

                    for i in range(len(cycle_edges)):
                        first = cycle_edges[i]
                        second = cycle_edges[(i + 1) % len(cycle_edges)]

                        if first == "rw" and second == "rw":
                            return True

                    continue

                if destination in path_nodes:
                    continue

                if search(
                    destination,
                    path_nodes + [destination],
                    path_edge_types + [edge_type]
                ):
                    return True

            return False

        return search(
            candidate_transaction,
            [candidate_transaction],
            []
        )