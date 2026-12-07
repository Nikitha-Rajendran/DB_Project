from pathlib import Path
import re
import subprocess


source = Path("tests/projectsampletests.serializablesnapshotisolation.txt")
out_dir = Path("tests/official")
out_dir.mkdir(parents=True, exist_ok=True)

text = source.read_text()

parts = re.split(
    r"(?=// Test \d+(?:\.\d+)?\b)",
    text
)

test_files = []

for part in parts:
    match = re.match(
        r"// Test (\d+(?:\.\d+)?)",
        part
    )

    if not match:
        continue

    test_number = match.group(1)
    safe_number = test_number.replace(".", "_")

    commands = []

    for line in part.splitlines():
        stripped = line.strip()

        if not stripped:
            continue

        if stripped.startswith("//"):
            continue

        if stripped.startswith("==="):
            break

        command = stripped.split("//", 1)[0].strip()

        if command:
            commands.append(command)

    if not commands:
        continue

    test_path = out_dir / f"test{safe_number}.txt"
    test_path.write_text(
        "\n".join(commands) + "\n"
    )

    test_files.append(
        (test_number, test_path)
    )


print(
    f"Created {len(test_files)} official test files.\n"
)

for test_number, test_path in test_files:
    print("=" * 60)
    print(f"TEST {test_number}")
    print("=" * 60)

    result = subprocess.run(
        ["./run.sh", str(test_path)],
        text=True,
        capture_output=True
    )

    print(result.stdout, end="")

    if result.stderr:
        print("\nSTDERR:")
        print(result.stderr, end="")

    print(
        f"\nExit code: {result.returncode}\n"
    )