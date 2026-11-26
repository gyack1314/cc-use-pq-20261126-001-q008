"""把档案库可暂停地迁建到独立目标目录，并在交接校验后切换。"""

import argparse
import json
from pathlib import Path

from strata.relocation.plan import Relocation
from strata.runtime.errors import VaultError


def parser() -> argparse.ArgumentParser:
    cli = argparse.ArgumentParser(description=__doc__)
    commands = cli.add_subparsers(dest="command", required=True)

    def pair(sub):
        sub.add_argument("--source", type=Path, required=True, help="Current vault directory")
        sub.add_argument("--target", type=Path, required=True, help="Empty relocation target directory")

    pair(commands.add_parser("start", help="Open a relocation into a fresh target directory"))
    sync = commands.add_parser("sync", help="Mirror catalog changes and deliver pending objects")
    pair(sync)
    sync.add_argument("--max-objects", type=int)
    sync.add_argument("--max-bytes", type=int)
    pair(commands.add_parser("status", help="Show verified bytes, undelivered changes, readiness"))
    verify = commands.add_parser("verify", help="Re-check objects recorded ready at the target")
    pair(verify)
    verify.add_argument("--after", default="")
    verify.add_argument("--limit", type=int, default=50)
    pair(commands.add_parser("check", help="Validate handover conditions without changing anything"))
    pair(commands.add_parser("cutover", help="Top up during the write stop and release the target"))
    pair(commands.add_parser("abort", help="Release source obligations and discard the target"))
    return cli


def execute(options) -> dict:
    relocation = Relocation(options.source, options.target)
    if options.command == "start":
        return relocation.start()
    if options.command == "sync":
        return relocation.sync(max_objects=options.max_objects, max_bytes=options.max_bytes)
    if options.command == "status":
        return relocation.status()
    if options.command == "verify":
        return relocation.verify(after=options.after, limit=options.limit)
    if options.command == "check":
        return relocation.check()
    if options.command == "cutover":
        return relocation.cutover()
    return relocation.abort()


def main() -> None:
    try:
        result = execute(parser().parse_args())
    except VaultError as error:
        print(json.dumps({"error": error.as_dict()}, ensure_ascii=False))
        raise SystemExit(2) from None
    except OSError as error:
        print(json.dumps({"error": {"code": "local_io", "message": str(error)}}, ensure_ascii=False))
        raise SystemExit(2) from None
    print(json.dumps(result, ensure_ascii=False, sort_keys=True))
    if result.get("ready") is False:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
