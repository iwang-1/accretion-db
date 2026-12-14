#!/usr/bin/env python3
"""Draw the output of examples/crash_demo.rs as the terminal picture in the README.

cargo run -q --locked --release --example crash_demo | python3 scripts/render_demo.py > docs/crash-demo.svg
"""
import sys
from xml.sax.saxutils import escape

lines = ["$ cargo run --release --example crash_demo"] + sys.stdin.read().rstrip().split("\n")
width, height = int(max(map(len, lines)) * 8.4) + 40, len(lines) * 20 + 30
print(f'<svg xmlns="http://www.w3.org/2000/svg" width="{width}" height="{height}" viewBox="0 0 {width} {height}">')
print(f'<rect width="{width}" height="{height}" rx="8" fill="#0d1117"/>')
print('<g font-family="ui-monospace,SFMono-Regular,Menlo,Consolas,monospace" font-size="14" fill="#e6edf3">')
for i, line in enumerate(lines):
    color = ' fill="#8b949e"' if line.startswith(("$", "seed cut")) else ""
    color = ' fill="#3fb950"' if line.startswith("  0 ") else color
    # textLength keeps the columns aligned whichever monospace font the viewer has.
    length = f' textLength="{len(line) * 8.4:.0f}"' if line else ""
    print(f'<text x="20" y="{i * 20 + 32}" xml:space="preserve"{length}{color}>{escape(line)}</text>')
print("</g>\n</svg>")
