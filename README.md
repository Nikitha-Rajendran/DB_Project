# DB_Project

# RepCRec

CSCI-GA.2434 — Advanced Database Systems, Fall 2026

## 1. System Requirements

- Python 3.10 or later
- Bash

The implementation uses the Python standard library. No additional Python packages are required for direct execution.

## 2. Execution

Extract DB_Project_Code.zip and run all commands from the extracted code directory containing run.sh.

Set the launcher permission if required:

```bash
chmod +x run.sh
```

Run a test using a file argument:

```bash
./run.sh tests/official/test1.txt
```

Run a test using standard input:

```bash
./run.sh < tests/official/test1.txt
```

Save the output to a file:

```bash
./run.sh tests/official/test1.txt > actual.txt
```

Each execution starts with a fresh database. Results are written to standard output. Input errors are written to standard error.

## 3. Source Files

| File | Description |
|---|---|
| `src/main.py` | Program entry point |
| `src/transaction_manager.py` | Transaction processing and validation |
| `src/data_manager.py` | Site management and version storage |
| `src/transaction.py` | Transaction state and operation history |
| `src/serialization_graph.py` | Dependency graph and cycle detection |
| `run.sh` | Execution script |

## 4. Testing

Run the 27 official sample tests:

```bash
python3 run_official_tests.py
```

Run the 30 additional tests:

```bash
python3 run_extra_tests.py
```

The additional tests include 26 file-based tests and four internal tests.

All 57 test cases were verified against their expected behaviour.

The expected behaviour of the 30 additional tests is documented in tests/EXPECTED_RESULTS.txt.

## 5. ReproZip Execution

Place the separately submitted DB_Project.rpz file in the extracted code directory. The following commands must be executed on a compatible Linux system.

The package `DB_Project.rpz` was generated on the NYU Linux
server using Python 3.12.7 and ReproZip 1.3.2 (x86_64).

Install ReproUnzip:

```bash
python3 -m pip install --user reprounzip
```

Unpack the package on a compatible Linux system:

```bash
reprounzip directory setup DB_Project.rpz reproduced_project
```

Execute the recorded test:

```bash
reprounzip directory run reproduced_project
```

To execute a different test, replace the input file:

```bash
reprounzip directory upload reproduced_project tests/official/test25.txt:arg
reprounzip directory run reproduced_project
```

The package was successfully verified using Tests 1 and 25.
Both executions returned the expected results with exit status 0.

## 6. Design Document

`Design_Document_Final.pdf` describes the system architecture, data structures, implementation and testing.
