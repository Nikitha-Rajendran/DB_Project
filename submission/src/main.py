import sys

from src.transaction_manager import TransactionManager


def main() -> None:
    """
    Purpose:
        Initializes the transaction manager and processes input commands.

    Inputs:
        Command lines received through standard input.

    Outputs:
        None.

    Side Effects:
        Creates a TransactionManager instance, processes commands,
        updates database state, and produces command-related output.
    """
        
    transaction_manager = TransactionManager()

    for line in sys.stdin:
        transaction_manager.process_line(line)


if __name__ == "__main__":
    main()