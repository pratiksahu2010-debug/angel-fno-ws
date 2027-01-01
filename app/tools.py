"""List underlyings that currently have NFO futures: python -m app.tools"""
import json
import urllib.request

from .instruments import MASTER_URL, parse_futures

if __name__ == "__main__":
    with urllib.request.urlopen(MASTER_URL, timeout=120) as r:  # noqa: S310 - fixed https URL
        rows = parse_futures(r.read())
    names = sorted({row["name"] for row in rows})
    print(json.dumps(names, indent=1), f"\n{len(names)} underlyings", sep="")
