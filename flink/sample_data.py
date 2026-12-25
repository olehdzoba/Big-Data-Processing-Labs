
import random
import sys
from pathlib import Path


def main():
    input_file = Path(sys.argv[1])
    percentage = float(sys.argv[2])

    output_file = input_file.with_name(
        f"{input_file.stem}_sampled_{percentage:g}{input_file.suffix}"
    )

    with input_file.open(encoding="utf-8") as f:
        lines = f.readlines()

    total = len(lines)
    target = round(total * percentage / 100)

    selected = set()

    while len(selected) < target:
        start = random.randrange(total)
        length = random.randint(1, 20)

        for i in range(start, min(start + length, total)):
            if len(selected) >= target:
                break
            selected.add(i)

    with output_file.open("w", encoding="utf-8") as f:
        for i in sorted(selected):
            f.write(lines[i])

    print(f"Sampled {len(selected)} / {total} lines")
    print(f"Output: {output_file}")


if __name__ == "__main__":
    main()
