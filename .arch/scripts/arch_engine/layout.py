"""Dashboard layout: nodes on a grid, placed by one global optimisation, edges routed along the gaps.

Placement anneals node cells to minimise, over straight edges between cell centres:
crossings, edges through other boxes, a stage frame holding another stage's node, flow edges pointing
left, and total length. Each move rescores only the edges touching the moved nodes.

Routing runs A* on the lattice of cell centres and the channels between cells, so an edge never
enters another box; edges sharing a channel get their own track.

The result is stored per container in .arch/layout.json. An unchanged container keeps its layout;
a changed one starts from the old cells and pays for every cell a known node moves, so a small
edit never reshuffles the picture.

Coordinates are grid units: a node sits at cell (c, r); route points use doubled coordinates
(even = cell centre line, odd = channel between cells). The dashboard turns them into pixels from
the measured node sizes. Needs numpy and numba; without them export-ui keeps the dashboard's own layout.
"""

import hashlib
import heapq
import json
import math
import random
from concurrent.futures import ThreadPoolExecutor
from typing import Any, Dict, List, Optional, Tuple

from .common import ARCH_DIR
from .graph import _iter_all_nodes

LAYOUT_FILE = ARCH_DIR / "layout.json"
LAYOUT_VERSION = 1
ROW_PX = 110            # cell height used for scoring
COL_GAP_PX = 70         # added to the widest node for the cell width used in scoring
W_CROSS, W_THROUGH, W_INTRUDE, W_BACK, W_LEN = 1.0, 2.0, 3.0, 1.5, 0.15
W_ANCHOR = 0.6          # per cell a known node moves away from its last place
SEED = 7

try:
    import numpy as np
    from numba import njit
except ImportError:     # pragma: no cover - exercised only where numpy or numba is missing
    np = njit = None


def _jit(f):
    return njit(cache=True, nogil=True)(f) if njit else f


def available() -> bool:
    return njit is not None


def _text_w(s: str) -> float:
    return sum(13.0 if ord(c) > 0x2E80 else 7.2 for c in s)


def _items(container: Dict[str, Any]) -> Tuple[List[Dict[str, Any]], List[Dict[str, Any]]]:
    raw = container.get("children") if "children" in container else container.get("nodes", [])
    nodes = [n for n in raw or [] if n.get("status") != "fog"]
    ids = {n["id"] for n in nodes}
    raw_edges = container.get("inner_edges") if "children" in container else container.get("edges", [])
    edges = [e for e in raw_edges or [] if e.get("from") in ids and e.get("to") in ids and e["from"] != e["to"]]
    return nodes, edges


def _fingerprint(nodes, edges) -> str:
    key = {
        "n": [[n["id"], n.get("label", ""), (n.get("stage") or "").strip()] for n in nodes],
        "e": [[e["from"], e["to"], e.get("kind", "primary"), bool(e.get("dep"))] for e in edges],
    }
    return hashlib.sha1(json.dumps(key, ensure_ascii=False, sort_keys=True).encode()).hexdigest()[:16]


# --------------------------------------------------------------------------- scoring
# Compiled loops: one step of the search costs a few microseconds. Graph data travels as one tuple G:
# (U, V, flow, half widths, cw, ch, incidence pointers, incidence edges, stage ids, stage count,
#  anchor x, anchor y).
HH = 25.0 - 3           # half height of a node box in scoring pixels
SAMPLES = 9             # points tested along an edge for passing through a box, t = 0.12 .. 0.88


@_jit
def _sign(v):
    return 1.0 if v > 0 else (-1.0 if v < 0 else 0.0)


@_jit
def _crosses(ax, ay, bx, by, cx, cy, dx, dy):
    d1 = _sign((bx - ax) * (cy - ay) - (by - ay) * (cx - ax))
    d2 = _sign((bx - ax) * (dy - ay) - (by - ay) * (dx - ax))
    d3 = _sign((dx - cx) * (ay - cy) - (dy - cy) * (ax - cx))
    d4 = _sign((dx - cx) * (by - cy) - (dy - cy) * (bx - cx))
    return d1 * d2 < 0 and d3 * d4 < 0


@_jit
def _through(ax, ay, bx, by, x, y, hw):
    for s in range(SAMPLES):
        t = 0.12 + 0.76 * s / (SAMPLES - 1)
        if abs(ax + (bx - ax) * t - x) < hw and abs(ay + (by - ay) * t - y) < HH:
            return True
    return False


@_jit
def _local(gx, gy, movers, G, inA):
    """The part of the objective that depends on the given nodes (inA: zeroed scratch, one slot per edge)."""
    U, V, flow, hw, cw, ch, ip, ie, sid, S, anx, any_ = G
    n, m = gx.shape[0], U.shape[0]
    A = np.empty(m, np.int64)
    k = 0
    for i in movers:
        for p in range(ip[i], ip[i + 1]):
            if not inA[ie[p]]:
                inA[ie[p]] = True
                A[k] = ie[p]
                k += 1
    c = 0.0
    for q in range(k):
        a = A[q]
        u, v = U[a], V[a]
        ax, ay, bx, by = gx[u] * cw, gy[u] * ch, gx[v] * cw, gy[v] * ch
        for e in range(m):
            if inA[e] and e <= a:        # a pair of moved edges is counted once
                continue
            if U[e] == u or U[e] == v or V[e] == u or V[e] == v:
                continue
            if _crosses(ax, ay, bx, by, gx[U[e]] * cw, gy[U[e]] * ch, gx[V[e]] * cw, gy[V[e]] * ch):
                c += W_CROSS
        for j in range(n):
            if j != u and j != v and _through(ax, ay, bx, by, gx[j] * cw, gy[j] * ch, hw[j]):
                c += W_THROUGH
        c += W_LEN * math.hypot(bx - ax, by - ay) / cw
        if flow[a] and gx[v] <= gx[u]:
            c += W_BACK
    for e in range(m):
        if inA[e]:
            continue
        ax, ay, bx, by = gx[U[e]] * cw, gy[U[e]] * ch, gx[V[e]] * cw, gy[V[e]] * ch
        for i in movers:
            if _through(ax, ay, bx, by, gx[i] * cw, gy[i] * ch, hw[i]):
                c += W_THROUGH
    for i in movers:
        if not math.isnan(anx[i]):
            c += W_ANCHOR * (abs(gx[i] - anx[i]) + abs(gy[i] - any_[i]))
    for q in range(k):
        inA[A[q]] = False
    return c


@_jit
def _stages(gx, gy, G):
    """Nodes sitting inside another stage's bounding box."""
    sid, S = G[8], G[9]
    if S < 2:
        return 0.0
    c = 0
    for s in range(S):
        x0 = y0 = np.inf
        x1 = y1 = -np.inf
        for i in range(gx.shape[0]):
            if sid[i] == s:
                x0, x1 = min(x0, gx[i]), max(x1, gx[i])
                y0, y1 = min(y0, gy[i]), max(y1, gy[i])
        for i in range(gx.shape[0]):
            if sid[i] != s and x0 <= gx[i] <= x1 and y0 <= gy[i] <= y1:
                c += 1
    return W_INTRUDE * c


@_jit
def _total(gx, gy, G):
    return _local(gx, gy, np.arange(gx.shape[0]), G, np.zeros(G[0].shape[0], np.bool_)) + _stages(gx, gy, G)


@_jit
def _anneal(gx, gy, cols, rows, iters, t0, seed, G):
    """Move a node to a random cell (swapping with its occupant); keep the best layout seen."""
    np.random.seed(seed)
    n = gx.shape[0]
    occ = np.full(cols * rows, -1, np.int64)
    for i in range(n):
        occ[int(gy[i]) * cols + int(gx[i])] = i
    inA = np.zeros(G[0].shape[0], np.bool_)
    mv = np.empty(2, np.int64)
    st = _stages(gx, gy, G)
    cur = best = 0.0          # objective relative to the start; only differences matter
    bx, by = gx.copy(), gy.copy()
    for it in range(iters):
        T = t0 * (0.02 / t0) ** (it / iters)
        i = np.random.randint(0, n)
        c, r = np.random.randint(0, cols), np.random.randint(0, rows)
        ox, oy = int(gx[i]), int(gy[i])
        if c == ox and r == oy:
            continue
        j = occ[r * cols + c]
        mv[0], mv[1] = i, j
        movers = mv[:1] if j < 0 else mv[:2]
        before = _local(gx, gy, movers, G, inA)
        gx[i], gy[i] = c, r
        if j >= 0:
            gx[j], gy[j] = ox, oy
        st_new = _stages(gx, gy, G)
        delta = _local(gx, gy, movers, G, inA) - before + st_new - st
        if delta <= 0 or np.random.random() < math.exp(-delta / T):
            cur += delta
            st = st_new
            occ[r * cols + c], occ[oy * cols + ox] = i, j
            if cur < best - 1e-9:
                best = cur
                bx[:] = gx
                by[:] = gy
        else:
            gx[i], gy[i] = ox, oy
            if j >= 0:
                gx[j], gy[j] = c, r
    return bx, by


def _graph(nodes, edges, anchors):
    ix = {x["id"]: i for i, x in enumerate(nodes)}
    n = len(nodes)
    U = np.array([ix[e["from"]] for e in edges], np.int64)
    V = np.array([ix[e["to"]] for e in edges], np.int64)
    flow = np.array([e.get("kind", "primary") != "feedback" and not e.get("dep") for e in edges], np.bool_)
    hw = np.array([(_text_w(x.get("label") or x["id"]) + 70) / 2 - 3 for x in nodes], float)
    cw = max(_text_w(x.get("label") or x["id"]) + 70 for x in nodes) + COL_GAP_PX
    inc = [[k for k in range(len(edges)) if i in (U[k], V[k])] for i in range(n)]
    ip = np.cumsum([0] + [len(x) for x in inc]).astype(np.int64)
    ie = np.array([k for x in inc for k in x], np.int64)
    names = [(x.get("stage") or "").strip() for x in nodes]
    stages = [s for k, s in enumerate(names) if s and s not in names[:k]]
    sid = np.array([stages.index(s) if s else -1 for s in names], np.int64)
    anx = np.array([a[0] for a in anchors], float)
    any_ = np.array([a[1] for a in anchors], float)
    return (U, V, flow, hw, float(cw), float(ROW_PX), ip, ie, sid, len(stages), anx, any_)


def _compact(gx, gy) -> Tuple[List[int], List[int]]:
    cs, rs = sorted(set(int(v) for v in gx)), sorted(set(int(v) for v in gy))
    return [cs.index(int(v)) for v in gx], [rs.index(int(v)) for v in gy]


def place(nodes, edges, prev: Optional[Dict[str, List[int]]] = None) -> Dict[str, List[int]]:
    n = len(nodes)
    if n == 0:
        return {}
    ids = [x["id"] for x in nodes]
    if n == 1:
        return {ids[0]: [0, 0]}
    rnd = random.Random(SEED)
    known = [v for v in ids if prev and v in prev]
    if known:
        # Warm start: old cells shifted by one so a new node can go anywhere around them.
        cols = max(prev[v][0] for v in known) + 3
        rows = max(prev[v][1] for v in known) + 3
        cell = {v: (prev[v][0] + 1, prev[v][1] + 1) for v in known}
        taken = set(cell.values())
        for v in ids:
            if v in cell:
                continue
            nb = [e["to"] if e["from"] == v else e["from"] for e in edges if v in (e["from"], e["to"])]
            c0 = next((cell[x] for x in nb if x in cell), (cols // 2, rows // 2))
            free = min(((c, r) for c in range(cols) for r in range(rows) if (c, r) not in taken),
                       key=lambda p: (abs(p[0] - c0[0]) + abs(p[1] - c0[1]), p))
            cell[v] = free
            taken.add(free)
        G = _graph(nodes, edges, [cell[v] if v in known else (np.nan, np.nan) for v in ids])
        gx = np.array([cell[v][0] for v in ids], float)
        gy = np.array([cell[v][1] for v in ids], float)
        gx, gy = _anneal(gx, gy, cols, rows, 150 * n + 1000, 0.6, SEED, G)
    else:
        cols = max(3, math.ceil(math.sqrt(n * 2.2)) + 1)
        rows = max(2, math.ceil(n / cols * 1.8) + 1)
        G = _graph(nodes, edges, [(np.nan, np.nan)] * n)
        # Steps grow with the nodes and the cells they can go to; a small container needs one run.
        restarts = 3 if n > 5 else 1
        iters = 1500 * n + 300 * cols * rows
        starts = [rnd.sample([(c, r) for c in range(cols) for r in range(rows)], n) for _ in range(restarts)]

        def run(k):
            gx = np.array([c for c, _ in starts[k]], float)
            gy = np.array([r for _, r in starts[k]], float)
            bx, by = _anneal(gx, gy, cols, rows, iters, 4.0, SEED + k, G)
            return _total(bx, by, G), k, bx, by

        with ThreadPoolExecutor() as pool:      # the compiled search releases the GIL
            _, _, gx, gy = min(pool.map(run, range(restarts)), key=lambda x: x[:2])
    cx, cy = _compact(gx, gy)
    return {v: [cx[i], cy[i]] for i, v in enumerate(ids)}


# --------------------------------------------------------------------------- routing
BEND, SHARE = 1.2, 1.6   # in cell-heights: a bend, and each earlier edge already on a channel segment


def route(nodes, edges, cells: Dict[str, List[int]]) -> List[Dict[str, Any]]:
    if not cells:
        return []
    cols = max(c for c, _ in cells.values()) + 1
    rows = max(r for _, r in cells.values()) + 1
    occupied = {(2 * c, 2 * r) for c, r in cells.values()}
    cw = max(_text_w(x.get("label") or x["id"]) + 70 for x in nodes) + COL_GAP_PX
    ux, uy = cw / 2 / ROW_PX, 0.5          # length of one lattice step, in cell heights
    xs, ys = range(-1, 2 * cols), range(-1, 2 * rows)

    def free(p):
        return p not in occupied and -1 <= p[0] <= 2 * cols - 1 and -1 <= p[1] <= 2 * rows - 1

    def port(v, side):
        c, r = cells[v]
        return {"r": (2 * c + 1, 2 * r), "l": (2 * c - 1, 2 * r), "t": (2 * c, 2 * r - 1), "b": (2 * c, 2 * r + 1)}[side]

    usage: Dict[Tuple[Tuple[int, int], Tuple[int, int]], int] = {}
    order = sorted(range(len(edges)), key=lambda k: (bool(edges[k].get("dep")),
                   abs(cells[edges[k]["from"]][0] - cells[edges[k]["to"]][0]) + abs(cells[edges[k]["from"]][1] - cells[edges[k]["to"]][1]), k))
    out: List[Optional[Dict[str, Any]]] = [None] * len(edges)
    for k in order:
        e = edges[k]
        u, v = e["from"], e["to"]
        targets = {port(v, s): s for s in "rltb" if free(port(v, s))}
        tx, ty = 2 * cells[v][0], 2 * cells[v][1]
        pq, seen = [], {}
        for s in "rltb":
            p = port(u, s)
            if free(p):
                d = (1, 0) if s == "r" else (-1, 0) if s == "l" else (0, -1) if s == "t" else (0, 1)
                heapq.heappush(pq, (abs(p[0] - tx) * ux + abs(p[1] - ty) * uy, 0.0, p, d, (s, p)))
        found = None
        while pq:
            _, g, p, d, path = heapq.heappop(pq)
            if (p, d) in seen and seen[(p, d)] <= g:
                continue
            seen[(p, d)] = g
            if p in targets:
                found = (path[0], path[1:], targets[p])
                break
            for nd in ((1, 0), (-1, 0), (0, 1), (0, -1)):
                q = (p[0] + nd[0], p[1] + nd[1])
                if not free(q) or nd == (-d[0], -d[1]):
                    continue
                seg = (min(p, q), max(p, q))
                g2 = g + (ux if nd[0] else uy) + (BEND if nd != d else 0) + SHARE * usage.get(seg, 0)
                heapq.heappush(pq, (g2 + abs(q[0] - tx) * ux + abs(q[1] - ty) * uy, g2, q, nd, path + (q,)))
        if not found:
            continue
        src, pts, dst = found
        # Corners only, with the node centres as virtual ends so a straight run out of a port is kept.
        full = [(2 * cells[u][0], 2 * cells[u][1])] + list(pts) + [(tx, ty)]
        corners = [full[0]]
        for a, b, c in zip(full, full[1:], full[2:]):
            if not ((a[0] == b[0] == c[0]) or (a[1] == b[1] == c[1])):
                corners.append(b)
        corners.append(full[-1])
        offs = [[0, 0] for _ in corners]
        for i in range(1, len(corners) - 2):
            a, b = corners[i], corners[i + 1]
            step = (0, 1 if b[1] > a[1] else -1) if a[0] == b[0] else (1 if b[0] > a[0] else -1, 0)
            segs, p = [], a
            while p != b:
                q = (p[0] + step[0], p[1] + step[1])
                segs.append((min(p, q), max(p, q)))
                p = q
            t = max([usage.get(s, 0) for s in segs] + [0])
            track = ((t + 1) // 2) * (1 if t % 2 else -1)
            axis = 0 if a[0] == b[0] else 1
            offs[i][axis] = offs[i + 1][axis] = track
            for s in segs:
                usage[s] = usage.get(s, 0) + 1
        out[k] = {"from": u, "to": v, "src": src, "dst": dst,
                  "pts": [[p[0], p[1], o[0], o[1]] for p, o in zip(corners[1:-1], offs[1:-1])]}
    return [r for r in out if r]


# --------------------------------------------------------------------------- containers and storage
def _containers(graph) -> List[Tuple[str, Dict[str, Any]]]:
    out = [("", graph)]
    for n in _iter_all_nodes(graph["nodes"]):
        if n.get("status") == "super_node":
            out.append((n["id"], n))
    return out


def _read() -> Dict[str, Any]:
    try:
        data = json.loads(LAYOUT_FILE.read_text(encoding="utf-8"))
        if data.get("version") == LAYOUT_VERSION:
            return data
    except (OSError, ValueError):
        pass
    return {"version": LAYOUT_VERSION, "containers": {}}


def compute(graph) -> Dict[str, Any]:
    """Layouts for the root and every subsystem; reuses or warm-starts from .arch/layout.json and saves it."""
    stored = _read()
    old = stored.get("containers", {})

    def lay(item):
        key, c = item
        nodes, edges = _items(c)
        fp = _fingerprint(nodes, edges)
        prev = old.get(key)
        if prev and prev.get("hash") == fp:
            return key, prev
        cells = place(nodes, edges, prev.get("cells") if prev else None)
        return key, {"hash": fp, "cells": cells, "routes": route(nodes, edges, cells)}

    with ThreadPoolExecutor() as pool:          # containers are independent
        result: Dict[str, Any] = dict(pool.map(lay, _containers(graph)))
    LAYOUT_FILE.write_text(json.dumps({"version": LAYOUT_VERSION, "containers": result}, ensure_ascii=False) + "\n",
                           encoding="utf-8")
    return result
