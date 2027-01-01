#!/usr/bin/env python3
# Check a selected release asset against the selected release checksum file.
import argparse
import hashlib
import json
import re
import sys
from pathlib import Path


class VerificationError(ValueError):
    pass


def check(asset, sums):
    if not asset.is_file() or asset.is_symlink() or not sums.is_file() or sums.is_symlink():
        raise VerificationError("missing_or_nonregular_file")
    if sums.stat().st_size > 1024 * 1024:
        raise VerificationError("oversized_checksum_file")
    matches = []
    for line in sums.read_text(encoding="ascii").splitlines():
        m = re.fullmatch(r"([a-fA-F0-9]{64})[ ]{2}([^/\\]+)", line)
        if m and m.group(2) == asset.name:
            matches.append(m.group(1).lower())
    if len(matches) != 1:
        raise VerificationError("missing_or_duplicate_asset_checksum")
    digest = hashlib.sha256()
    with asset.open("rb") as f:
        for chunk in iter(lambda: f.read(1024 * 1024), b""):
            digest.update(chunk)
    if digest.hexdigest() != matches[0]:
        raise VerificationError("sha256_mismatch")
    return {"ok": True, "filename": asset.name, "sha256": digest.hexdigest()}


def main():
    p = argparse.ArgumentParser(description="Verify a WeComOrca release asset")
    p.add_argument("--asset", required=True, type=Path)
    p.add_argument("--checksums", required=True, type=Path)
    a = p.parse_args()
    try:
        print(json.dumps(check(a.asset, a.checksums)))
    except VerificationError as e:
        code = str(e)
    except (OSError, ValueError):
        code = "unreadable_release_asset_or_checksums"
    else:
        return 0
    print(json.dumps({"ok": False, "error": code}))
    return 1


if __name__ == "__main__":
    sys.exit(main())
