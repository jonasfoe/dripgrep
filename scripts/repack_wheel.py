#!/usr/bin/env python3
"""Locate a signed Windows executable, copy it to dest, and repack a Python wheel."""

from __future__ import annotations

import argparse
import base64
import csv
import glob
import hashlib
import io
import os
import shutil
import tempfile
import zipfile


def find_signed_binary(signed_dir: str, bin_name: str, tmp_dir: str) -> str:
    """Find the signed binary directly under signed_dir or inside a downloaded zip."""
    target_lower = bin_name.lower()
    direct_matches: list[str] = []
    zip_files: list[str] = []

    for root, _, files in os.walk(signed_dir):
        for fname in files:
            full_path = os.path.join(root, fname)
            if fname.lower() == target_lower:
                direct_matches.append(full_path)
            elif fname.lower().endswith(".zip"):
                zip_files.append(full_path)

    if len(direct_matches) == 1:
        return direct_matches[0]
    if len(direct_matches) > 1:
        raise RuntimeError(
            f"Expected 1 direct '{bin_name}' match in '{signed_dir}', found {direct_matches}"
        )

    zip_matches: list[tuple[str, str]] = []
    for zpath in sorted(zip_files):
        with zipfile.ZipFile(zpath, "r") as zf:
            for member in zf.namelist():
                if os.path.basename(member.rstrip("/")).lower() == target_lower:
                    zip_matches.append((zpath, member))

    if len(zip_matches) == 1:
        zpath, member = zip_matches[0]
        extracted = os.path.join(tmp_dir, bin_name)
        with zipfile.ZipFile(zpath, "r") as zf:
            with zf.open(member) as src, open(extracted, "wb") as dst:
                shutil.copyfileobj(src, dst)
        return extracted

    if len(zip_matches) > 1:
        raise RuntimeError(
            f"Expected 1 zipped '{bin_name}' match in '{signed_dir}', found {zip_matches}"
        )

    listing: list[str] = []
    for root, _, files in os.walk(signed_dir):
        for fname in files:
            listing.append(os.path.relpath(os.path.join(root, fname), signed_dir))
    raise RuntimeError(
        f"Could not find signed '{bin_name}' in '{signed_dir}'. Contents: {sorted(listing)}"
    )


def update_record(record_bytes: bytes, target_member: str, digest_b64: str, size: int) -> bytes:
    """Rewrite a PEP 427 RECORD file updating only target_member's hash and size."""
    text = record_bytes.decode("utf-8")
    rows = list(csv.reader(io.StringIO(text)))
    updated = False
    out = io.StringIO()
    writer = csv.writer(out, lineterminator="\n")

    for row in rows:
        if not row:
            continue
        if row[0] == target_member:
            writer.writerow([target_member, f"sha256={digest_b64}", str(size)])
            updated = True
        else:
            writer.writerow(row)

    if not updated:
        raise RuntimeError(f"RECORD file did not contain entry for '{target_member}'")

    return out.getvalue().encode("utf-8")


def repack_wheel(wheel_path: str, signed_bytes: bytes, bin_name: str) -> str:
    """Replace .data/scripts/<bin_name> and update *.dist-info/RECORD atomically."""
    suffix = f".data/scripts/{bin_name}"
    with zipfile.ZipFile(wheel_path, "r") as zin:
        names = zin.namelist()
        bin_matches = [n for n in names if n.lower().endswith(suffix.lower())]
        record_matches = [n for n in names if n.endswith(".dist-info/RECORD")]

        if len(bin_matches) != 1:
            raise RuntimeError(
                f"Expected 1 wheel member ending with '{suffix}' in '{wheel_path}', found {bin_matches}"
            )
        if len(record_matches) != 1:
            raise RuntimeError(
                f"Expected 1 '*.dist-info/RECORD' in '{wheel_path}', found {record_matches}"
            )

        target_member = bin_matches[0]
        record_member = record_matches[0]

        digest = hashlib.sha256(signed_bytes).digest()
        digest_b64 = base64.urlsafe_b64encode(digest).rstrip(b"=").decode("ascii")
        new_record = update_record(zin.read(record_member), target_member, digest_b64, len(signed_bytes))

        wheel_dir = os.path.dirname(os.path.abspath(wheel_path))
        fd, tmp_wheel = tempfile.mkstemp(prefix=".repack-", suffix=".whl", dir=wheel_dir)
        os.close(fd)
        try:
            with zipfile.ZipFile(tmp_wheel, "w") as zout:
                for info in zin.infolist():
                    out_info = zipfile.ZipInfo(filename=info.filename, date_time=info.date_time)
                    out_info.compress_type = info.compress_type
                    out_info.external_attr = info.external_attr
                    out_info.create_system = info.create_system

                    if info.filename == target_member:
                        zout.writestr(out_info, signed_bytes)
                    elif info.filename == record_member:
                        zout.writestr(out_info, new_record)
                    else:
                        zout.writestr(out_info, zin.read(info.filename))
            os.replace(tmp_wheel, wheel_path)
        except Exception:
            if os.path.exists(tmp_wheel):
                os.remove(tmp_wheel)
            raise

    return digest_b64


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--signed-dir", required=True, help="Directory containing signed output")
    parser.add_argument("--dest-exe", required=True, help="Destination path for staged executable")
    parser.add_argument("--wheel-glob", required=True, help="Glob matching the single built wheel")
    parser.add_argument("--bin-name", default="dripgrep.exe", help="Executable filename")
    args = parser.parse_args()

    wheels = glob.glob(args.wheel_glob)
    if len(wheels) != 1:
        raise RuntimeError(f"Expected 1 wheel matching '{args.wheel_glob}', found {wheels}")
    wheel_path = wheels[0]

    with tempfile.TemporaryDirectory() as tmp_dir:
        signed_exe = find_signed_binary(args.signed_dir, args.bin_name, tmp_dir)
        with open(signed_exe, "rb") as f:
            signed_bytes = f.read()

        os.makedirs(os.path.dirname(os.path.abspath(args.dest_exe)), exist_ok=True)
        shutil.copy2(signed_exe, args.dest_exe)

    digest_b64 = repack_wheel(wheel_path, signed_bytes, args.bin_name)
    print(
        f"Repacked {wheel_path} and updated {args.dest_exe} "
        f"({len(signed_bytes)} bytes, sha256={digest_b64})"
    )


if __name__ == "__main__":
    main()
