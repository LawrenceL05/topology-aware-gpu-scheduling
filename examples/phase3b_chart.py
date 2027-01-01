"""Render the pilot's six matched comparisons as an accessible SVG."""
import csv
from pathlib import Path
import sys


def render(root):
    with (root.parent/"phase3.csv").open() as f:
        runs = list(csv.DictReader(f))
    with (root/"maxima.csv").open() as f:
        maxima = list(csv.DictReader(f))
    svg = ['<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 1000 640" role="img">',
           '<title>Mean latency and longest worker step interval for six matched pairs</title>',
           '<desc>In each pair the slower pass had a worker interval of at least 818 milliseconds.</desc>',
           '<rect width="1000" height="640" fill="#fafafa"/>',
           '<g font-family="Arial, sans-serif" fill="#16314b">']

    def label(x, y, text, size=15, bold=False):
        weight = 700 if bold else 400
        svg.append(f'<text x="{x}" y="{y}" font-size="{size}" font-weight="{weight}">{text}</text>')

    label(32, 40, "The slower pass in each pair had a long gap between batch starts", 24, True)
    label(32, 71, "Qwen3-1.7B    /    2 × RTX 3090    /    12 feedback passes in execution order", 16)
    label(32, 115, "Block / delay", 15, True)
    label(195, 115, "Policy", 15, True)
    for left, maximum, title in [(330, 600, "Mean latency (ms)"), (660, 1400, "Longest step interval (ms)")]:
        label(left, 115, title, 15, True)
        for tick in [0, maximum//2, maximum]:
            x = left + tick*240/maximum
            svg.append(f'<path d="M{x},148 v414" stroke="#dce3e8"/>')
            label(x-4, 141, str(tick), 12)
    for i, pair in enumerate(((1,2),(4,5),(7,8),(9,10),(11,12),(13,14))):
        y = 171 + 70*i
        r = runs[pair[0]-1]
        delay = {"12":"GPU 0 +12", "-12":"GPU 1 +12", "0":"No delay"}[r["delay_ms"]]
        label(32, y+14, r["block"]+"   /   "+delay, 15, True)
        for j, run in enumerate(pair):
            r = runs[run-1]
            ep = r["policy"] == "feedback_endpoint"
            color = "#b45218" if ep else "#146b89"
            row = y+j*26
            label(195,row,"Endpoint" if ep else "Compute")
            gap = max(float(v["longest_ms"]) for v in maxima if int(v["run"])==run)
            for left, maximum, v in [(330,600,float(r["mean_ms"])),(660,1400,gap)]:
                width = v*240/maximum
                svg.append(f'<rect x="{left}" y="{row-13}" width="{width:.2f}" height="14" fill="{color}"/>')
                label(left+int(width)+7, row, f"{v:.1f}",14)
    label(32, 598, "Latency covers scored arrivals. Step intervals include warm-up and take the maximum across both workers.", 15)
    label(32, 621, "Each pair shares one input trace. Worker timestamps measure host activity, not GPU kernel execution.", 15)
    svg.append("</g></svg>")
    (root/"pairs.svg").write_text("\n".join(svg)+"\n",encoding="utf-8")


if __name__ == "__main__":
    render(Path(sys.argv[1]))
