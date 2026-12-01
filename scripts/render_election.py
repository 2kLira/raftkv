#!/usr/bin/env python3
"""Render docs/election.svg from a real simulator run.

    cargo run --release -q -p sim --example election_timeline > results/election.json
    python3 scripts/render_election.py results/election.json docs/election.svg

Nothing in the picture is drawn by hand: node roles, terms, timings and the
write-throughput strip all come from the JSON the simulator printed.
"""
import json
import math
import sys

src, dst = sys.argv[1], sys.argv[2]
d = json.load(open(src))
N = d["nodes"]
roles = d["roles"]
acks = sorted(d["write_acks"])
cut = next(e["t"] for e in d["nemesis"] if e["action"] == "isolate-leader")
heal = next(e["t"] for e in d["nemesis"] if e["action"] == "heal")
isolated = int(d["isolated"].split("n")[-1])


def state_at(t):
    s = {n: ("follower", 0) for n in range(1, N + 1)}
    for r in roles:
        if r["t"] <= t:
            s[r["node"]] = (r["role"], r["term"])
    return s


def first(pred, after=0):
    return next(r for r in roles if r["t"] >= after and pred(r))


lead1 = first(lambda r: r["role"] == "leader")
lead2 = first(lambda r: r["role"] == "leader", after=cut)
stepdown = first(lambda r: r["node"] == isolated and r["role"] == "follower", after=cut)
precand = first(lambda r: r["node"] == isolated and r["role"] == "precandidate", after=stepdown["t"])
rejoin = first(lambda r: r["node"] == isolated and r["role"] == "follower", after=heal)
gap = lead2["t"] - cut
term_iso = precand["term"]

# (time, caption, partitioned, seconds on screen)
frames = [
    (0, "5 nodes boot as followers, term 0", False, 1.0),
    (lead1["t"], f"n{lead1['node']} wins PreVote, then the vote: leader of term {lead1['term']}", False, 1.6),
    (cut, f"network partition: leader n{isolated} is cut off from everyone", True, 2.4),
    (lead2["t"], f"n{lead2['node']} elected for term {lead2['term']}, {gap} ms after the cut. n{isolated} still believes it leads term {lead1['term']}", True, 3.4),
    (stepdown["t"], f"n{isolated} hears no quorum for an election timeout: CheckQuorum makes it step down", True, 2.6),
    (precand["t"], f"n{isolated} tries PreVote. Nobody answers, so its term stays {term_iso}: no inflation", True, 2.6),
    (rejoin["t"], f"partition heals: n{isolated} rejoins as follower of term {rejoin['term']}, no disruptive election", False, 3.0),
]
STATIC = 3  # frame shown where animation does not run

W, H = 760, 505
CX, CY, R = 215, 240, 108
TOTAL = sum(f[3] for f in frames)
INK, MUTED, FAINT, BG, ACCENT = "#111111", "#6b6b6b", "#d9d9d4", "#fafaf7", "#c2410c"


def pos(n):
    a = -math.pi / 2 + 2 * math.pi * (n - 1) / N
    return CX + R * math.cos(a), CY + R * math.sin(a)


def node_svg(n, role, term, iso):
    x, y = pos(n)
    r = 30
    if role == "leader":
        circ = f'<circle cx="{x:.1f}" cy="{y:.1f}" r="{r}" fill="{INK}"/>'
        txt = BG
    elif role in ("candidate", "precandidate"):
        dash = ' stroke-dasharray="5 4"' if role == "precandidate" else ""
        circ = f'<circle cx="{x:.1f}" cy="{y:.1f}" r="{r}" fill="{BG}" stroke="{ACCENT}" stroke-width="2.5"{dash}/>'
        txt = ACCENT
    else:
        circ = f'<circle cx="{x:.1f}" cy="{y:.1f}" r="{r}" fill="{BG}" stroke="{INK}" stroke-width="1.5"/>'
        txt = INK
    op = ' opacity="0.45"' if iso else ""
    return (
        f'<g{op}>{circ}'
        f'<text x="{x:.1f}" y="{y + 5:.1f}" text-anchor="middle" font-size="15" font-weight="600" fill="{txt}">n{n}</text>'
        f'<text x="{x:.1f}" y="{(y - r - 8) if iso else (y + r + 17):.1f}" text-anchor="middle" font-size="11" fill="{MUTED}">{role} · t{term}</text></g>'
    )


def partition_svg():
    # A dashed wall between the isolated node and the rest.
    x, y = pos(isolated)
    ang = math.atan2(y - CY, x - CX)
    mx, my = CX + 0.62 * R * math.cos(ang), CY + 0.62 * R * math.sin(ang)
    px, py = -math.sin(ang), math.cos(ang)
    L = 70
    return (
        f'<line x1="{mx - L * px:.1f}" y1="{my - L * py:.1f}" x2="{mx + L * px:.1f}" y2="{my + L * py:.1f}" '
        f'stroke="{ACCENT}" stroke-width="2" stroke-dasharray="7 5"/>'
    )


# Write-throughput strip: acknowledged appends per 50 ms bucket.
T_END = max(rejoin["t"] + 400, heal + 600)
B = 50
nb = T_END // B + 1
counts = [0] * nb
for a in acks:
    if a < T_END:
        counts[a // B] += 1
SX, SY, SW, SH = 40, 400, W - 80, 42
mx = max(counts) or 1


def tx(t):
    return SX + SW * t / T_END


bars = "".join(
    f'<rect x="{tx(i * B):.1f}" y="{SY + SH - SH * c / mx:.1f}" width="{SW * B / T_END - 1:.1f}" height="{SH * c / mx:.1f}" fill="{INK}" opacity="0.8"/>'
    for i, c in enumerate(counts)
    if c
)
shade = f'<rect x="{tx(cut):.1f}" y="{SY - 4}" width="{tx(heal) - tx(cut):.1f}" height="{SH + 8}" fill="{ACCENT}" opacity="0.08"/>'

css = [f"svg{{font-family:ui-monospace,SFMono-Regular,Menlo,Consolas,monospace}}"]
groups = []
acc = 0.0
for i, (t, caption, part, hold) in enumerate(frames):
    a, b = 100 * acc / TOTAL, 100 * (acc + hold) / TOTAL
    acc += hold
    base = 1 if i == STATIC else 0
    css.append(
        f"@keyframes f{i}{{0%{{opacity:0}}{a:.3f}%{{opacity:1}}{b:.3f}%{{opacity:0}}100%{{opacity:0}}}}"
        f".f{i}{{opacity:{base};animation:f{i} {TOTAL:.1f}s step-end infinite}}"
    )
    st = state_at(t)
    in_cut = part
    g = [f'<g class="f{i}">']
    if in_cut:
        g.append(partition_svg())
    for n in range(1, N + 1):
        role, term = st[n]
        g.append(node_svg(n, role, term, in_cut and n == isolated))
    done = sum(1 for a in acks if a <= t)
    g.append(f'<text x="420" y="92" font-size="12" fill="{MUTED}">t = {t} ms</text>')
    # caption, wrapped at ~36 chars
    words, lines, cur = caption.split(), [], ""
    for w in words:
        if len(cur) + len(w) + 1 > 34:
            lines.append(cur)
            cur = w
        else:
            cur = (cur + " " + w).strip()
    lines.append(cur)
    for k, line in enumerate(lines):
        g.append(f'<text x="420" y="{122 + 21 * k}" font-size="13" fill="{INK}">{line}</text>')
    g.append(f'<text x="420" y="{132 + 21 * len(lines) + 14}" font-size="12" fill="{MUTED}">writes acknowledged so far: {done}</text>')
    g.append(f'<line x1="{tx(t):.1f}" y1="{SY - 8}" x2="{tx(t):.1f}" y2="{SY + SH + 6}" stroke="{ACCENT}" stroke-width="2"/>')
    g.append("</g>")
    groups.append("".join(g))

svg = f"""<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {W} {H}" width="100%" role="img" aria-label="Leader election during a network partition, replayed from simulator seed {d['seed']}">
<style>{''.join(css)}</style>
<rect width="{W}" height="{H}" fill="{BG}"/>
<text x="40" y="38" font-size="14" fill="{INK}" font-weight="600">leader election during a partition</text>
<text x="40" y="58" font-size="11" fill="{MUTED}">replayed from simulator seed {d['seed']} · history checked: {d['verdict']}</text>
{shade}{bars}
<line x1="{SX}" y1="{SY + SH}" x2="{SX + SW}" y2="{SY + SH}" stroke="{FAINT}"/>
<text x="{SX}" y="{SY + SH + 34}" font-size="11" fill="{MUTED}">acknowledged writes per {B} ms</text>
<text x="{SX + SW}" y="{SY + SH + 34}" font-size="11" fill="{MUTED}" text-anchor="end">{T_END} ms</text>
<text x="{tx(cut):.1f}" y="{SY - 12}" font-size="10" fill="{ACCENT}">partition</text>
<line x1="{tx(cut):.1f}" y1="{SY + SH + 4}" x2="{tx(lead2['t']):.1f}" y2="{SY + SH + 4}" stroke="{ACCENT}" stroke-width="3"/>
<text x="{tx(lead2['t']) + 6:.1f}" y="{SY + SH + 20}" font-size="10" fill="{ACCENT}">{gap} ms without a leader</text>
{''.join(groups)}
</svg>
"""
open(dst, "w").write(svg)
print(f"wrote {dst}: {len(frames)} frames, election gap {gap} ms, {len(acks)} writes acknowledged")
