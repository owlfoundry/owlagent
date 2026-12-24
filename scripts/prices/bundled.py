#!/usr/bin/env python3
"""Sync a curated v2 snapshot from a pinned upstream revision, or validate it offline."""

import argparse
from decimal import Decimal
from hashlib import sha256
import json
from pathlib import Path
from urllib.request import urlopen

DATA = Path(__file__).resolve().parents[2] / "crates/owlagent-prices/data"
UPSTREAM = "8ab48c28698bb6335d50b02bd9766f2149d1d9cc"
ORIGIN = f"https://raw.githubusercontent.com/pydantic/genai-prices/{UPSTREAM}"
FEED = "prices/new_data/v2/data.json"
PRICES_SHA256 = "ca62d70463de570fda6051b7bc3b1ee0ead0d779dedcb816e5c5e293a006cad9"
NOTICE_SHA256 = "ab47bf0bbd619cd73e16fd7873c7e0798e7aa62bcc9ae2fc79cbcb9799e609f6"
MODELS = {
    "anthropic": "claude-2 claude-3-haiku claude-haiku-4-5 claude-sonnet-4-5 claude-sonnet-4-6 claude-opus-4-6 claude-opus-4-8".split(),
    "deepseek": "deepseek-chat deepseek-reasoner deepseek-v3.2 deepseek-v4-pro deepseek-v4-flash".split(),
    "google": "gemini-2.5-flash gemini-2.5-pro gemini-3-flash-preview gemini-3-pro-preview gemini-3.1-flash-lite gemini-3.1-pro-preview".split(),
    "openai": "gpt-4o gpt-4o-mini gpt-4.1 gpt-4.1-mini gpt-5 gpt-5-mini gpt-5-nano gpt-5.3 gpt-5.3-codex gpt-5.4 gpt-5.4-mini gpt-5.5 gpt-5.6-luna gpt-5.6-sol".split(),
}


def unique(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError(f"duplicate JSON key: {key}")
        result[key] = value
    return result


def decode(data):
    return json.loads(data, parse_float=Decimal, parse_int=Decimal, object_pairs_hook=unique)


def encode(value):
    if isinstance(value, Decimal):
        # Keep the precise coefficient and scale; never round-trip through a binary float.
        if not value.is_finite() or value.is_signed():
            raise ValueError("invalid price")
        return str(value)
    if isinstance(value, dict):
        return "{" + ",".join(f"{encode(k)}:{encode(v)}" for k, v in sorted(value.items())) + "}"
    if isinstance(value, list):
        return "[" + ",".join(map(encode, value)) + "]"
    return json.dumps(value, ensure_ascii=False, separators=(",", ":"), allow_nan=False)


def compact(feed):
    providers = {provider["id"]: provider for provider in feed}
    result = []
    for provider, ids in sorted(MODELS.items()):
        source = providers[provider]
        models = {model["id"]: model for model in source["models"]}
        entry = {"id": provider, "models": []}
        if "provider_match" in source:
            entry["provider_match"] = source["provider_match"]
        for model_id in sorted(ids):
            model = models[model_id]
            entry["models"].append({k: model[k] for k in ("id", "match", "prices", "price_variants") if k in model})
        result.append(entry)
    result = (encode(result) + "\n").encode("utf-8")
    if len(result) > 64 * 1024:
        raise ValueError("bundled pricing data exceeds 64 KiB")
    return result


def get(path, limit):
    with urlopen(f"{ORIGIN}/{path}", timeout=15) as response:
        data = response.read(limit + 1)
    if len(data) > limit:
        raise ValueError(f"{path} exceeds its download limit")
    return data


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--sync", action="store_true", help="download the pinned input and MIT notice")
    mode.add_argument("--check", action="store_true", help="validate the bundled snapshot offline")
    args = parser.parse_args()
    snapshot = DATA / "prices.json"
    license_file = DATA / "LICENSE-MIT"
    if args.sync:
        contents = compact(decode(get(FEED, 4 * 1024 * 1024)))
        notice = get("LICENSE", 4096)
    else:
        contents = snapshot.read_bytes()
        notice = license_file.read_bytes()
    for name, data, expected in ((snapshot.name, contents, PRICES_SHA256), (license_file.name, notice, NOTICE_SHA256)):
        if sha256(data).hexdigest() != expected:
            raise ValueError(f"{name} does not match the reviewed SHA-256")
    if args.sync:
        snapshot.write_bytes(contents)
        license_file.write_bytes(notice)
    print(f"Bundled genai-prices v2: {len(contents)} bytes ({UPSTREAM})")


if __name__ == "__main__":
    main()
