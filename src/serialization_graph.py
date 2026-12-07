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
        """
        Purpose:
            Initializes an empty serialization graph.

        Inputs:
            None beyond the current instance.

        Outputs:
            None.

        Side Effects:
            Initializes the edges dictionary.
        """
        # transaction_id -> list of outgoing edges
        self.edges: dict[str, list[tuple[str, str]]] = {}

    def add_transaction(self, transaction_id: str) -> None:
        """
        Purpose:
            Adds a transaction node to the serialization graph.

        Inputs:
            transaction_id: Identifier of the transaction.

        Outputs:
            None.

        Side Effects:
            Creates an empty outgoing edge list if the transaction
            does not already exist in the graph.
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
        Purpose:
            Adds a directed dependency between two transactions.

        Inputs:
            source: Identifier of the source transaction.
            destination: Identifier of the destination transaction.
            edge_type: Dependency type, either rw, wr, or ww.

        Outputs:
            None.

        Side Effects:
            Creates missing transaction nodes and adds the dependency
            to the source transaction's outgoing edge list.
            Duplicate edges are not added.
        """
        self.add_transaction(source)
        self.add_transaction(destination)

        edge = (destination, edge_type)

        if edge not in self.edges[source]:
            self.edges[source].append(edge)

    def remove_transaction(self, transaction_id: str) -> None:
        """
        Purpose:
            Removes a transaction and its associated dependencies.

        Inputs:
            transaction_id: Identifier of the transaction to remove.

        Outputs:
            None.

        Side Effects:
            Removes the transaction node and all incoming and
            outgoing edges associated with it.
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
        Purpose:
            Detects whether the directed graph contains any cycle
            using depth-first search.

        Inputs:
            None beyond the current graph instance.

        Outputs:
            True if a directed cycle exists; otherwise False.

        Side Effects:
            None. The serialization graph remains unchanged.
        """

        visited = set()
        recursion_stack = set()

        def dfs(node: str) -> bool:
            """
            Purpose:
                Recursively explores outgoing edges to detect a cycle.

            Inputs:
                node: Identifier of the transaction being explored.

            Outputs:
                True if a cycle is detected; otherwise False.

            Side Effects:
                Updates the enclosing visited and recursion_stack sets.
                Does not modify the serialization graph.
            """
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
        Purpose:
            Detects a cycle involving the candidate transaction
            that contains two consecutive rw dependencies,
            including across the cycle boundary.

        Inputs:
            candidate_transaction: Identifier of the transaction
                being evaluated for commit.

        Outputs:
            True if a qualifying cycle exists; otherwise False.

        Side Effects:
            None. The serialization graph remains unchanged.
        """

        def search(
            current: str,
            path_nodes: list[str],
            path_edge_types: list[str]
        ) -> bool:
            """
            Purpose:
                Recursively explores paths from the candidate
                transaction to identify qualifying SSI cycles.

            Inputs:
                current: Identifier of the current transaction.
                path_nodes: Transaction identifiers along the current path.
                path_edge_types: Dependency types along the current path.

            Outputs:
                True if a cycle containing the candidate transaction
                and two consecutive rw edges is detected;
                otherwise False.

            Side Effects:
                None. Recursive calls use new path lists without
                modifying the serialization graph.
            """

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