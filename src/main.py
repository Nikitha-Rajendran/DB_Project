import sys

from src.transaction_manager import TransactionManager


def main() -> None:
    transaction_manager = TransactionManager()

    for line in sys.stdin:
        transaction_manager.process_line(line)


if __name__ == "__main__":
    main()