from pathlib import Path
import subprocess

CASES = {
    "extra01_repeated_fail_recover": """
begin(T1)
fail(2)
recover(2)
fail(2)
R(T1,x1)
recover(2)
R(T1,x2)
end(T1)
""",

    "extra02_all_replicas_unavailable": """
begin(T1)
fail(1)
fail(2)
fail(3)
fail(4)
fail(5)
fail(6)
fail(7)
fail(8)
fail(9)
fail(10)
W(T1,x2,99)
recover(3)
end(T1)
dump()
""",

    "extra03_recovered_replica_snapshot": """
fail(1)
recover(1)
begin(T1)
fail(2)
fail(3)
fail(4)
fail(5)
fail(6)
fail(7)
fail(8)
fail(9)
fail(10)
R(T1,x2)
recover(5)
end(T1)
""",

    "extra04_begin_before_failure": """
begin(T1)
fail(1)
fail(2)
fail(3)
fail(4)
fail(5)
fail(6)
fail(7)
fail(8)
fail(9)
fail(10)
recover(6)
R(T1,x6)
end(T1)
""",

    "extra05_three_transaction_rw_cycle": """
begin(T1)
begin(T2)
begin(T3)
R(T1,x1)
W(T1,x2,101)
R(T2,x2)
W(T2,x3,202)
R(T3,x3)
W(T3,x1,303)
end(T1)
end(T2)
end(T3)
""",

    "extra06_rw_chain_without_cycle": """
begin(T1)
begin(T2)
begin(T3)
R(T1,x2)
R(T2,x4)
W(T2,x2,22)
W(T3,x4,44)
end(T3)
end(T2)
end(T1)
""",

    "extra07_fifo_wait_order": """
begin(T1)
begin(T2)
fail(2)
R(T2,x1)
W(T2,x4,222)
R(T1,x1)
W(T1,x6,111)
recover(2)
end(T2)
end(T1)
""",

    "extra08_zero_copy_odd_write": """
fail(2)
begin(T1)
W(T1,x1,111)
recover(2)
end(T1)
dump()
""",

    "extra09_duplicate_site_events": """
begin(T1)
fail(2)
fail(2)
recover(2)
recover(2)
R(T1,x1)
end(T1)
""",

    "extra10_aborted_writer_no_fcw": """
begin(T1)
W(T1,x2,111)
fail(2)
end(T1)
begin(T2)
W(T2,x2,222)
end(T2)
""",

    "extra11_old_commit_not_fcw": """
begin(T1)
W(T1,x2,111)
end(T1)
begin(T2)
W(T2,x2,222)
end(T2)
""",

    "extra12_repeated_write_same_variable": """
begin(T1)
W(T1,x2,111)
W(T1,x2,222)
R(T1,x2)
end(T1)
dump()
""",

    "extra13_active_transaction_not_in_graph": """
begin(T1)
begin(T2)

R(T1,x2)
W(T1,x4,14)

R(T2,x4)
W(T2,x2,22)

end(T2)
end(T1)
""",


"extra15_cycle_not_involving_candidate": """
begin(T1)
begin(T2)

R(T1,x2)
W(T1,x4,14)

R(T2,x4)
W(T2,x2,22)

end(T2)

begin(T3)
R(T3,x6)
end(T3)

end(T1)
""",

"extra16_validation_priority_available_copies_first": """
begin(T1)
begin(T2)

W(T1,x2,111)
W(T2,x2,222)

fail(2)

end(T2)
end(T1)
""",

"extra17_validation_priority_fcw_before_ssi": """
begin(T1)
begin(T2)

R(T1,x2)
R(T2,x4)

W(T1,x4,44)
W(T2,x2,22)

W(T1,x6,66)
W(T2,x6,606)

end(T1)
end(T2)
""",

"extra18_repeated_reads_same_snapshot": """
begin(T1)
R(T1,x2)

begin(T2)
W(T2,x2,222)
end(T2)

R(T1,x2)
end(T1)
""",

"extra19_read_then_own_write_then_read": """
begin(T1)
R(T1,x2)
W(T1,x2,222)
R(T1,x2)
end(T1)
""",

"extra20_wait_not_reprinted_on_unrelated_recovery": """
fail(2)
begin(T1)
R(T1,x1)

fail(3)
recover(3)

recover(2)
end(T1)
""",

"extra21_eof_with_active_waiting_transaction": """
fail(2)
begin(T1)
R(T1,x1)
""",

"extra22_dump_committed_not_tentative": """
begin(T1)
W(T1,x2,222)
dump()

begin(T2)
W(T2,x4,444)
end(T2)

fail(2)
dump()
""",

"extra24_repeated_write_after_site_failure": """
begin(T1)
W(T1,x2,111)
fail(1)
recover(1)
W(T1,x2,222)
end(T1)
""",

"extra25_queued_read_write_end": """
fail(2)
begin(T1)
R(T1,x1)
W(T1,x4,444)
R(T1,x4)
end(T1)
recover(2)
""",

"extra26_duplicate_begin_and_completed_transaction": """
begin(T1)
W(T1,x2,111)
begin(T1)
R(T1,x2)
end(T1)
end(T1)
W(T1,x2,999)
R(T1,x2)
begin(T2)
R(T2,x2)
end(T2)
""",

"extra27_operations_after_abort": """
begin(T1)
W(T1,x2,111)
fail(1)
end(T1)
recover(1)
W(T1,x2,999)
R(T1,x2)
end(T1)
begin(T2)
R(T2,x2)
end(T2)
""",

"extra30_simultaneous_transaction_retries": """
fail(2)
begin(T1)
begin(T2)
begin(T3)
R(T3,x1)
R(T1,x1)
R(T2,x1)
W(T3,x4,333)
W(T1,x6,111)
W(T2,x8,222)
end(T3)
end(T1)
end(T2)
recover(2)
""",
}

out_dir = Path("tests/extra")
out_dir.mkdir(parents=True, exist_ok=True)

for name, body in CASES.items():
    path = out_dir / f"{name}.txt"
    path.write_text(body.strip() + "\n")

    print("=" * 70)
    print(name)
    print("=" * 70)

    result = subprocess.run(
        ["./run.sh", str(path)],
        text=True,
        capture_output=True
    )

    print("STDOUT:")
    print(result.stdout, end="")

    if result.stderr:
        print("STDERR:")
        print(result.stderr, end="")

    print(f"EXIT CODE: {result.returncode}\n")
    assert result.returncode == 0, f"{name} failed"

from src.serialization_graph import SerializationGraph

print("=" * 70)
print("extra14_cycle_without_two_consecutive_rw")
print("=" * 70)

graph = SerializationGraph()

graph.add_edge("T1", "T2", "rw")
graph.add_edge("T2", "T3", "wr")
graph.add_edge("T3", "T1", "ww")

result = graph.dangerous_cycle("T3")
assert result is False, "Unexpected dangerous cycle"

print(f"dangerous_cycle(T3) = {result}")
print("EXPECTED: False")
print()

from src.transaction_manager import TransactionManager

print("=" * 70)
print("extra23_divergent_replica_ww_dependency")
print("=" * 70)

tm = TransactionManager()

commands = [
    "fail(1)",
    "begin(T1)",
    "W(T1,x2,200)",
    "end(T1)",
    "recover(1)",
    "begin(T2)",
    "W(T2,x2,300)",
    "end(T2)"
]

for command in commands:
    tm.process_line(command)

assert ("T2", "ww") in tm.serialization_graph.edges["T1"], \
    "Missing WW dependency T1 -> T2"

print("PASS: WW dependency correctly recorded")

print("=" * 70)
print("extra28_long_mixed_dependency_cycle")
print("=" * 70)

graph = SerializationGraph()

graph.add_edge("T1", "T2", "rw")
graph.add_edge("T2", "T3", "rw")
graph.add_edge("T3", "T4", "wr")
graph.add_edge("T4", "T5", "ww")
graph.add_edge("T5", "T1", "wr")

assert graph.dangerous_cycle("T5") is True

print("PASS: Mixed-dependency cycle detected")

print("=" * 70)
print("extra29_wraparound_rw_cycle")
print("=" * 70)

graph = SerializationGraph()

graph.add_edge("T1", "T2", "rw")
graph.add_edge("T2", "T3", "wr")
graph.add_edge("T3", "T4", "ww")
graph.add_edge("T4", "T1", "rw")

assert graph.dangerous_cycle("T1") is True

print("PASS: Wraparound RW cycle detected")