#!/usr/bin/env python3
"""Generate crisp, deterministic emulated terminal hero assets for dripgrep.

Runs the real `dripgrep` binary inside a PTY against assets/demo-cli,
parses its real ANSI SGR escape sequences, renders vector SVG frames via rsvg-convert,
and encodes a 2-pass palette-optimized GIF and H.264 MP4 into assets/.
"""

import concurrent.futures
import html
import os
import pty
import re
import subprocess
import tempfile
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent
DEMO_DIR = REPO_ROOT / "assets" / "demo-cli"
RELEASE_BIN = REPO_ROOT / "target" / "release" / "dripgrep"
DEBUG_BIN = REPO_ROOT / "target" / "debug" / "dripgrep"


def pick_dripgrep_bin() -> Path:
    candidates = [p for p in (RELEASE_BIN, DEBUG_BIN) if p.exists()]
    if candidates:
        return max(candidates, key=lambda p: p.stat().st_mtime)
    raise SystemExit(f"Missing dripgrep binary at {RELEASE_BIN} or {DEBUG_BIN}")
OUT_GIF = REPO_ROOT / "assets" / "demo-cli.gif"
OUT_MP4 = REPO_ROOT / "assets" / "demo-cli.mp4"
OUT_PREVIEW_DIR = REPO_ROOT / "target" / "cli-gif-previews"

# Canvas geometry (crisp 1:1 pixels, 29 terminal rows x ~105 cols)
WIDTH = 960
HEIGHT = 656
PAD_OUTER = 0
TITLEBAR_H = 38
TERM_PAD_X = 22
TERM_PAD_Y = 18
FONT_SIZE = 14.0
LINE_HEIGHT = 20.0
CHAR_WIDTH = 7.05  # Measured advance for Ubuntu Sans Mono 14px (0.503em)

# Drip brand dark slate palette (standard 16-color ANSI SGR mapped cleanly)
BG_WINDOW = "#0F172A"
BG_TITLEBAR = "#1E293B"
BORDER_COLOR = "#334155"
FG_DEFAULT = "#E2E8F0"
FG_DIM = "#64748B"
FG_PROMPT_DIR = "#38BDF8"
FG_PROMPT_SYM = "#34D399"
FG_CMD = "#F8FAFC"
CURSOR_COLOR = "#06B6D4"

ANSI_FG_MAP = {
    30: "#475569",
    31: "#FB7185",  # coral-red (match highlight)
    32: "#4ADE80",  # emerald green (row numbers)
    33: "#FBBF24",  # warm amber (table names / warnings)
    34: "#60A5FA",  # sky blue
    35: "#C084FC",  # lavender magenta (file paths)
    36: "#22D3EE",  # Drip cyan (columns / [schema])
    37: "#E2E8F0",
    90: "#64748B",
    91: "#FDA4AF",
    92: "#86EFAC",
    93: "#FDE047",
    94: "#93C5FD",
    95: "#D8B4FE",
    96: "#67E8F9",
    97: "#FFFFFF",
}

SGR_RE = re.compile(r"\x1b\[([0-9;]*)m")


def run_pty_command(argv: list[str], cwd: Path) -> str:
    """Run a command attached to a real PTY and return raw output with ANSI escapes."""
    master, slave = pty.openpty()
    env = os.environ.copy()
    env.pop("NO_COLOR", None)
    env["TERM"] = "xterm-256color"
    proc = subprocess.Popen(
        argv,
        cwd=str(cwd),
        stdin=slave,
        stdout=slave,
        stderr=slave,
        env=env,
    )
    os.close(slave)
    buf = bytearray()
    while True:
        try:
            chunk = os.read(master, 4096)
            if not chunk:
                break
            buf.extend(chunk)
        except OSError:
            break
    proc.wait()
    os.close(master)
    return buf.decode("utf-8", errors="replace").replace("\r\n", "\n")


def parse_ansi_line(line: str) -> list[tuple[str, str, bool]]:
    """Parse a single ANSI-styled line into [(text, fill_hex, is_bold)]."""
    segments: list[tuple[str, str, bool]] = []
    fg = FG_DEFAULT
    bold = False
    dim = False
    pos = 0

    for m in SGR_RE.finditer(line):
        if m.start() > pos:
            text = line[pos : m.start()]
            color = FG_DIM if (dim and fg == FG_DEFAULT) else fg
            segments.append((text, color, bold))
        codes_str = m.group(1)
        codes = [int(c) for c in codes_str.split(";") if c] if codes_str else [0]
        for code in codes:
            if code == 0:
                fg = FG_DEFAULT
                bold = False
                dim = False
            elif code == 1:
                bold = True
            elif code == 2:
                dim = True
            elif code == 22:
                bold = False
                dim = False
            elif code in ANSI_FG_MAP:
                fg = ANSI_FG_MAP[code]
                if code == 33 and bold:
                    fg = "#FACC15"
            elif code == 39:
                fg = FG_DEFAULT
        pos = m.end()

    if pos < len(line):
        text = line[pos:]
        color = FG_DIM if (dim and fg == FG_DEFAULT) else fg
        segments.append((text, color, bold))

    return segments


def prompt_segments(cmd_text: str, cursor_on: bool = False) -> list[tuple[str, str, bool]]:
    segs = [
        ("~/demo-cli", FG_PROMPT_DIR, True),
        (" $ ", FG_PROMPT_SYM, True),
    ]
    if cmd_text:
        segs.append((cmd_text, FG_CMD, False))
    if cursor_on:
        segs.append(("█", CURSOR_COLOR, False))
    return segs


def render_svg(
    lines: list[list[tuple[str, str, bool]]],
    badge_text: str = "",
) -> str:
    """Render terminal screen state to a crisp standalone SVG document."""
    text_elems = []
    y0 = TITLEBAR_H + TERM_PAD_Y + FONT_SIZE

    for row_idx, segs in enumerate(lines):
        y = y0 + row_idx * LINE_HEIGHT
        if not segs:
            continue
        tspans = []
        for txt, color, is_bold in segs:
            esc = html.escape(txt)
            weight = ' font-weight="700"' if is_bold else ""
            tspans.append(f'<tspan fill="{color}"{weight}>{esc}</tspan>')
        text_elems.append(
            f'  <text x="{TERM_PAD_X}" y="{y:.1f}" xml:space="preserve">{"".join(tspans)}</text>'
        )

    badge_elem = ""
    if badge_text:
        bw = len(badge_text) * 7.2 + 20
        bx = WIDTH - bw - 14
        badge_elem = (
            f'  <rect x="{bx:.1f}" y="9" width="{bw:.1f}" height="20" rx="10" '
            f'fill="#0F172A" stroke="#334155" stroke-width="1"/>\n'
            f'  <text x="{bx + bw / 2:.1f}" y="22.8" text-anchor="middle" '
            f'font-family="Ubuntu Sans, DejaVu Sans, sans-serif" font-size="11.5" '
            f'font-weight="600" fill="#38BDF8">{html.escape(badge_text)}</text>'
        )

    return f"""<svg xmlns="http://www.w3.org/2000/svg" width="{WIDTH}" height="{HEIGHT}" viewBox="0 0 {WIDTH} {HEIGHT}">
  <defs>
    <clipPath id="win">
      <rect x="0.5" y="0.5" width="{WIDTH - 1}" height="{HEIGHT - 1}" rx="12" ry="12"/>
    </clipPath>
  </defs>
  <g clip-path="url(#win)">
    <rect x="0" y="0" width="{WIDTH}" height="{HEIGHT}" fill="{BG_WINDOW}"/>
    <rect x="0" y="0" width="{WIDTH}" height="{TITLEBAR_H}" fill="{BG_TITLEBAR}"/>
    <line x1="0" y1="{TITLEBAR_H}" x2="{WIDTH}" y2="{TITLEBAR_H}" stroke="{BORDER_COLOR}" stroke-width="1"/>
    <circle cx="20" cy="19" r="6" fill="#EF4444" opacity="0.85"/>
    <circle cx="40" cy="19" r="6" fill="#F59E0B" opacity="0.85"/>
    <circle cx="60" cy="19" r="6" fill="#22C55E" opacity="0.85"/>
    <text x="{WIDTH / 2:.1f}" y="23.5" text-anchor="middle"
          font-family="Ubuntu Sans, DejaVu Sans, sans-serif" font-size="13"
          font-weight="500" fill="#94A3B8">dripgrep — ~/demo-cli</text>
{badge_elem}
    <g font-family="Ubuntu Sans Mono, DejaVu Sans Mono, monospace" font-size="{FONT_SIZE}">
{chr(10).join(text_elems)}
    </g>
  </g>
  <rect x="0.5" y="0.5" width="{WIDTH - 1}" height="{HEIGHT - 1}" rx="12" ry="12"
        fill="none" stroke="{BORDER_COLOR}" stroke-width="1"/>
</svg>
"""


def build_ls_lines() -> list[list[tuple[str, str, bool]]]:
    """Two clean aligned rows showing all 8 mixed files in demo-cli."""
    row1 = [
        ("albums.parquet", "#E2E8F0", False),
        ("    ", "#E2E8F0", False),
        ("billing.xlsx", "#E2E8F0", False),
        ("      ", "#E2E8F0", False),
        ("customers.sqlite", "#E2E8F0", False),
        ("   ", "#E2E8F0", False),
        ("playlists.csv", "#E2E8F0", False),
    ]
    row2 = [
        ("backup-2025.zip", "#FB7185", True),
        ("   ", "#E2E8F0", False),
        ("catalog.duckdb", "#E2E8F0", False),
        ("    ", "#E2E8F0", False),
        ("exports.tar", "#FB7185", True),
        ("        ", "#E2E8F0", False),
        ("tracks.feather", "#E2E8F0", False),
    ]
    return [row1, row2]


def order_warning_last(raw: str) -> list[str]:
    """Keep real lines intact; place any stderr warning neatly at the bottom for clean reading."""
    lines = raw.rstrip("\n").split("\n")
    warnings = [l for l in lines if "warning:" in l]
    body = [l for l in lines if "warning:" not in l]
    while body and body[-1] == "":
        body.pop()
    if warnings:
        return body + [""] + warnings
    return body


def main() -> None:
    dripgrep_bin = pick_dripgrep_bin()
    print(f"Using binary: {dripgrep_bin}")

    # Capture real PTY output from dripgrep (deterministic -j 1 file order for tidy layout,
    # while displaying the clean natural command string)
    cmd1_display = 'dripgrep -m 3 "Queen"'
    cmd1_raw = run_pty_command(
        [str(dripgrep_bin), "-j", "1", "-m", "3", "Queen"], DEMO_DIR
    )

    cmd2_display = 'dripgrep --catalog -m 3'
    cmd2_raw = run_pty_command(
        [str(dripgrep_bin), "-j", "1", "--catalog", "-m", "3"], DEMO_DIR
    )

    cmd3_display = 'dripgrep --head -m 3 albums.parquet catalog.duckdb playlists.csv'
    cmd3_raw = run_pty_command(
        [
            str(dripgrep_bin),
            "-j",
            "1",
            "--head",
            "-m",
            "3",
            "albums.parquet",
            "catalog.duckdb",
            "playlists.csv",
        ],
        DEMO_DIR,
    )

    cmd4_display = 'dripgrep -z --where "ArtistId:51"'
    cmd4_raw = run_pty_command(
        [str(dripgrep_bin), "-j", "1", "-z", "--where", "ArtistId:51"], DEMO_DIR
    )

    cmd1_lines = [parse_ansi_line(l) for l in order_warning_last(cmd1_raw)]
    cmd2_lines = [parse_ansi_line(l) for l in order_warning_last(cmd2_raw)]
    cmd3_lines = [parse_ansi_line(l) for l in order_warning_last(cmd3_raw)]
    cmd4_lines = [parse_ansi_line(l) for l in order_warning_last(cmd4_raw)]

    print(
        f"Captured real output line counts: cmd1={len(cmd1_lines)}, "
        f"cmd2={len(cmd2_lines)}, cmd3={len(cmd3_lines)}, cmd4={len(cmd4_lines)}"
    )

    # Build timeline of (svg_str, duration_seconds, preview_name_or_None)
    frames: list[tuple[str, float, str | None]] = []

    def add_typing(
        prefix_lines: list[list[tuple[str, str, bool]]],
        cmd: str,
        badge: str,
        char_dt: float = 0.048,
        pre_pause: float = 0.35,
        post_pause: float = 0.25,
    ) -> None:
        if pre_pause > 0:
            frames.append((render_svg(prefix_lines + [prompt_segments("", True)], badge), pre_pause, None))
        for i in range(1, len(cmd) + 1):
            partial = cmd[:i]
            dt = char_dt * (1.35 if cmd[i - 1] == " " else 1.0)
            frames.append(
                (
                    render_svg(prefix_lines + [prompt_segments(partial, True)], badge),
                    dt,
                    None,
                )
            )
        if post_pause > 0:
            frames.append(
                (
                    render_svg(prefix_lines + [prompt_segments(cmd, True)], badge),
                    post_pause,
                    None,
                )
            )

    def add_pause_with_blink(
        screen_lines: list[list[tuple[str, str, bool]]],
        total_sec: float,
        badge: str,
        preview_name: str | None = None,
    ) -> None:
        elapsed = 0.0
        cursor_on = True
        first = True
        while elapsed < total_sec - 1e-6:
            step = min(0.55, total_sec - elapsed)
            full = screen_lines + [prompt_segments("", cursor_on)]
            frames.append((render_svg(full, badge), step, preview_name if first else None))
            first = False
            elapsed += step
            cursor_on = not cursor_on

    # Scene 1: ls + cross-format search on the same screen
    ls_out = build_ls_lines()
    add_typing([], "ls", "1/4  Cross-format grep", char_dt=0.07, pre_pause=0.45, post_pause=0.2)
    after_ls = [prompt_segments("ls")] + ls_out + [[]]
    add_pause_with_blink(after_ls[:-1], 1.1, "1/4  Cross-format grep")

    add_typing(after_ls, cmd1_display, "1/4  Cross-format grep", char_dt=0.048, pre_pause=0.15, post_pause=0.22)
    scene1_done = after_ls + [prompt_segments(cmd1_display)] + cmd1_lines
    add_pause_with_blink(scene1_done, 4.0, "1/4  Cross-format grep", preview_name="scene1-grep.png")

    # Scene 2: instant schema catalog across SQLite, DuckDB, Parquet, Arrow, CSV, .tar
    add_typing([], cmd2_display, "2/4  Instant schema catalog", char_dt=0.042, pre_pause=0.35, post_pause=0.22)
    scene2_done = [prompt_segments(cmd2_display)] + cmd2_lines
    add_pause_with_blink(scene2_done, 4.5, "2/4  Instant schema catalog", preview_name="scene2-catalog.png")

    # Scene 3: quick multi-format table preview (--head)
    add_typing([], cmd3_display, "3/4  Table preview (--head)", char_dt=0.036, pre_pause=0.35, post_pause=0.22)
    scene3_done = [prompt_segments(cmd3_display)] + cmd3_lines
    add_pause_with_blink(scene3_done, 4.5, "3/4  Table preview (--head)", preview_name="scene3-head.png")

    # Scene 4: typed --where trace + compressed .zip (-z)
    add_typing([], cmd4_display, "4/4  Typed --where + -z archive", char_dt=0.042, pre_pause=0.35, post_pause=0.22)
    scene4_done = [prompt_segments(cmd4_display)] + cmd4_lines
    add_pause_with_blink(scene4_done, 4.5, "4/4  Typed --where + -z archive", preview_name="scene4-where-zip.png")

    OUT_GIF.parent.mkdir(parents=True, exist_ok=True)
    OUT_PREVIEW_DIR.mkdir(parents=True, exist_ok=True)

    with tempfile.TemporaryDirectory() as td:
        tmp = Path(td)
        concat_lines = []
        last_png = None

        def render_frame(item: tuple[int, str, str | None]) -> tuple[int, Path]:
            idx, svg_str, preview_name = item
            svg_path = tmp / f"frame_{idx:04d}.svg"
            png_path = tmp / f"frame_{idx:04d}.png"
            svg_path.write_text(svg_str, encoding="utf-8")
            subprocess.run(
                ["rsvg-convert", "-w", str(WIDTH), "-h", str(HEIGHT), str(svg_path), "-o", str(png_path)],
                check=True,
            )
            if preview_name:
                (OUT_PREVIEW_DIR / preview_name).write_bytes(png_path.read_bytes())
            return idx, png_path

        jobs = [(idx, svg_str, preview_name) for idx, (svg_str, _, preview_name) in enumerate(frames)]
        with concurrent.futures.ThreadPoolExecutor() as pool:
            rendered = dict(pool.map(render_frame, jobs))

        for idx, (_, duration, _) in enumerate(frames):
            png_path = rendered[idx]
            concat_lines.append(f"file '{png_path}'")
            concat_lines.append(f"duration {duration:.4f}")
            last_png = png_path

        # ffmpeg concat demuxer requires repeating the final file
        if last_png is not None:
            concat_lines.append(f"file '{last_png}'")

        concat_file = tmp / "frames.txt"
        concat_file.write_text("\n".join(concat_lines) + "\n", encoding="utf-8")

        palette_png = tmp / "palette.png"
        subprocess.run(
            [
                "ffmpeg",
                "-y",
                "-f",
                "concat",
                "-safe",
                "0",
                "-i",
                str(concat_file),
                "-vf",
                "palettegen=max_colors=64:stats_mode=diff",
                str(palette_png),
            ],
            check=True,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        subprocess.run(
            [
                "ffmpeg",
                "-y",
                "-f",
                "concat",
                "-safe",
                "0",
                "-i",
                str(concat_file),
                "-i",
                str(palette_png),
                "-vsync",
                "vfr",
                "-lavfi",
                "paletteuse=dither=none:diff_mode=rectangle",
                "-gifflags",
                "+transdiff+offsetting",
                "-loop",
                "0",
                str(OUT_GIF),
            ],
            check=True,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        subprocess.run(
            [
                "ffmpeg",
                "-y",
                "-f",
                "concat",
                "-safe",
                "0",
                "-i",
                str(concat_file),
                "-f",
                "lavfi",
                "-i",
                f"color=c=#090D16:s={WIDTH}x{HEIGHT}:r=30",
                "-filter_complex",
                "[1:v][0:v]overlay=0:0:shortest=1,fps=30,format=yuv420p",
                "-c:v",
                "libx264",
                "-crf",
                "18",
                "-preset",
                "slow",
                "-movflags",
                "+faststart",
                str(OUT_MP4),
            ],
            check=True,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )

    size_kb = OUT_GIF.stat().st_size / 1024.0
    mp4_kb = OUT_MP4.stat().st_size / 1024.0
    total_dur = sum(d for _, d, _ in frames)
    print(f"Wrote {OUT_GIF} ({size_kb:.1f} KiB, {len(frames)} keyframes, {total_dur:.1f}s)")
    print(f"Wrote {OUT_MP4} ({mp4_kb:.1f} KiB, {total_dur:.1f}s)")


if __name__ == "__main__":
    main()
