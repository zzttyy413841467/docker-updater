"""Command-line interface for docker-updater."""

from __future__ import annotations

import argparse
import json
import logging
import os
import signal
import sys
from typing import Any

from .config import DEFAULT_DATA_DIR, Database
from .docker_client import DockerAPIError, DockerClient
from .scheduler import Scheduler
from .server import create_server
from .updater import UpdaterEngine, format_bytes


def _setup_logging(verbose: bool = False) -> None:
    level = logging.DEBUG if verbose else logging.INFO
    logging.basicConfig(
        level=level,
        format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )


def _make_runtime(args: argparse.Namespace) -> tuple[Database, UpdaterEngine]:
    db_path = args.db or os.path.join(args.data_dir, "updater.db")
    db = Database(db_path)
    docker = DockerClient(host=args.docker_host)
    engine = UpdaterEngine(db, docker)
    return db, engine


def _print_table(headers: list[str], rows: list[list[str]]) -> None:
    if not rows:
        print("(空)")
        return
    widths = [len(h) for h in headers]
    for row in rows:
        for i, cell in enumerate(row):
            widths[i] = max(widths[i], len(cell))
    fmt = "  ".join(f"{{:<{w}}}" for w in widths)
    print(fmt.format(*headers))
    print("  ".join("-" * w for w in widths))
    for row in rows:
        print(fmt.format(*row))


def cmd_serve(args: argparse.Namespace) -> int:
    db, engine = _make_runtime(args)
    scheduler = Scheduler(
        db,
        lambda source: engine.run_watched_updates(trigger_source=source),
    )
    if not args.no_scheduler:
        scheduler.start()

    server = create_server(args.host, args.port, db, engine, scheduler=scheduler)
    logging.getLogger("docker_updater").info(
        "Docker Updater Web UI running at http://%s:%d (Docker: %s)",
        args.host,
        args.port,
        engine.docker.host,
    )

    def _shutdown(signum: int, frame: Any) -> None:
        logging.getLogger("docker_updater").info("Shutting down...")
        scheduler.stop()
        server.shutdown()

    signal.signal(signal.SIGTERM, _shutdown)
    signal.signal(signal.SIGINT, _shutdown)

    try:
        server.serve_forever()
    finally:
        scheduler.stop()
        server.server_close()
        db.close()
    return 0


def cmd_list(args: argparse.Namespace) -> int:
    db, engine = _make_runtime(args)
    try:
        items = engine.list_containers_view()
        if args.watched:
            items = [i for i in items if i["watched"]]
        if args.json:
            print(json.dumps(items, ensure_ascii=False, indent=2))
            return 0
        rows = []
        for i in items:
            watch_str = f"是({i['mode']}/{i['watch_source']})" if i["watched"] else "否"
            upd_str = "有更新" if i["update_available"] else (i["last_check_status"] or "-")
            rows.append([i["name"], i["image"], i["state"], watch_str, upd_str])
        _print_table(["CONTAINER", "IMAGE", "STATE", "WATCH", "STATUS"], rows)
        return 0
    finally:
        db.close()


def cmd_watch(args: argparse.Namespace) -> int:
    db, _ = _make_runtime(args)
    try:
        cfg = db.set_container_config(
            args.container,
            watched=True,
            mode=args.mode,
            strategy=args.strategy,
            note=args.note,
        )
        print(f"已关注容器 {cfg['container_name']} (模式: {cfg['mode']}, 策略: {cfg['strategy']})")
        return 0
    finally:
        db.close()


def cmd_unwatch(args: argparse.Namespace) -> int:
    db, _ = _make_runtime(args)
    try:
        db.set_container_config(args.container, watched=False)
        print(f"已取消关注容器 {args.container}")
        return 0
    finally:
        db.close()


def cmd_check(args: argparse.Namespace) -> int:
    db, engine = _make_runtime(args)
    try:
        res = engine.check_all(
            only_watched=args.only_watched,
            container_name=args.container,
            allow_pull_fallback=args.pull_fallback,
            trigger_source="cli",
        )
        if args.json:
            print(json.dumps(res, ensure_ascii=False, indent=2))
            return 0
        rows = [
            [r.get("container", ""), r.get("image", ""), r.get("status", ""), r.get("message", "")]
            for r in res["results"]
        ]
        _print_table(["CONTAINER", "IMAGE", "STATUS", "MESSAGE"], rows)
        print(f"\n共检查 {res['checked']} 个容器，发现 {res['updates_available']} 个更新")
        return 0
    finally:
        db.close()


def cmd_update(args: argparse.Namespace) -> int:
    db, engine = _make_runtime(args)
    try:
        if args.container:
            res = engine.update_container(
                args.container,
                trigger_source="cli",
                dry_run=True if args.dry_run else None,
            )
            if args.json:
                print(json.dumps(res, ensure_ascii=False, indent=2))
            else:
                print(f"[{res['status']}] {res['container']}: {res['message']}")
            return 0 if res["status"] not in ("failed", "rolled_back") else 1

        res = engine.run_watched_updates(
            trigger_source="cli",
            dry_run=True if args.dry_run else None,
        )
        if args.json:
            print(json.dumps(res, ensure_ascii=False, indent=2))
        else:
            for r in res["results"]:
                print(f"[{r.get('status')}] {r.get('container')}: {r.get('message')}")
            print(
                f"\n处理完成: {res['processed']} 个, 更新成功: {res['updated']}, "
                f"失败/回滚: {res['failed']}, 通知: {res['notified']}"
            )
            if res["pruned_bytes"]:
                print(f"悬空镜像释放空间: {format_bytes(res['pruned_bytes'])}")
        return 0 if res["failed"] == 0 else 1
    finally:
        db.close()


def cmd_rules(args: argparse.Namespace) -> int:
    db, engine = _make_runtime(args)
    try:
        if args.rules_cmd == "list":
            rules = db.list_rules()
            if args.json:
                print(json.dumps(rules, ensure_ascii=False, indent=2))
                return 0
            rows = [
                [str(r["id"]), r["pattern"], r["action"], r["mode"], "启用" if r["enabled"] else "禁用", r["note"]]
                for r in rules
            ]
            _print_table(["ID", "PATTERN", "ACTION", "MODE", "ENABLED", "NOTE"], rows)
            return 0
        if args.rules_cmd == "add":
            r = db.add_rule(args.pattern, action=args.action, mode=args.mode, note=args.note)
            print(f"已添加规则 #{r['id']}: {r['pattern']} ({r['action']}/{r['mode']})")
            return 0
        if args.rules_cmd == "rm":
            ok = db.delete_rule(args.rule_id)
            print("已删除" if ok else "规则不存在")
            return 0 if ok else 1
        return 1
    finally:
        db.close()


def cmd_history(args: argparse.Namespace) -> int:
    db, _ = _make_runtime(args)
    try:
        items = db.list_history(limit=args.limit, container_name=args.container)
        if args.json:
            print(json.dumps(items, ensure_ascii=False, indent=2))
            return 0
        rows = [
            [
                h["timestamp"],
                h["container_name"] or "-",
                h["action"],
                h["status"],
                format_bytes(h["reclaimed_bytes"]) if h["reclaimed_bytes"] else "-",
                h["message"],
            ]
            for h in items
        ]
        _print_table(["TIME", "CONTAINER", "ACTION", "STATUS", "RECLAIMED", "MESSAGE"], rows)
        return 0
    finally:
        db.close()


def cmd_prune(args: argparse.Namespace) -> int:
    db, engine = _make_runtime(args)
    try:
        res = engine.prune_dangling_images(trigger_source="cli")
        print(res["message"])
        return 0 if res["status"] == "success" else 1
    finally:
        db.close()


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="docker-updater",
        description="Docker 镜像更新与容器重建管理工具",
    )
    parser.add_argument("--data-dir", default=DEFAULT_DATA_DIR, help="数据目录（默认 ./data）")
    parser.add_argument("--db", default=None, help="SQLite 数据库路径")
    parser.add_argument(
        "--docker-host",
        default=os.environ.get("DOCKER_HOST"),
        help="Docker API 地址，默认 unix:///var/run/docker.sock",
    )
    parser.add_argument("-v", "--verbose", action="store_true", help="输出调试日志")

    sub = parser.add_subparsers(dest="command", required=True)

    p_serve = sub.add_parser("serve", help="启动 Web 管理界面与后台定时更新服务")
    p_serve.add_argument("--host", default=os.environ.get("UPDATER_HOST", "0.0.0.0"))
    p_serve.add_argument("--port", type=int, default=int(os.environ.get("UPDATER_PORT", "8099")))
    p_serve.add_argument("--no-scheduler", action="store_true", help="不启用后台定时任务")
    p_serve.set_defaults(func=cmd_serve)

    p_list = sub.add_parser("list", help="列出所有容器及关注状态")
    p_list.add_argument("--watched", action="store_true", help="仅显示已关注的容器")
    p_list.add_argument("--json", action="store_true")
    p_list.set_defaults(func=cmd_list)

    p_watch = sub.add_parser("watch", help="关注指定容器")
    p_watch.add_argument("container", help="容器名称")
    p_watch.add_argument("--mode", choices=["auto", "notify"], default="auto")
    p_watch.add_argument("--strategy", choices=["auto", "api", "compose"], default="auto")
    p_watch.add_argument("--note", default="")
    p_watch.set_defaults(func=cmd_watch)

    p_unwatch = sub.add_parser("unwatch", help="取消关注指定容器")
    p_unwatch.add_argument("container", help="容器名称")
    p_unwatch.set_defaults(func=cmd_unwatch)

    p_check = sub.add_parser("check", help="检查镜像更新")
    p_check.add_argument("container", nargs="?", help="可选：只检查指定容器")
    p_check.add_argument("--only-watched", action="store_true")
    p_check.add_argument("--pull-fallback", action="store_true", help="HEAD 检查不可用时回退为拉取检查")
    p_check.add_argument("--json", action="store_true")
    p_check.set_defaults(func=cmd_check)

    p_upd = sub.add_parser("update", help="更新镜像、重建容器并删除老镜像")
    p_upd.add_argument("container", nargs="?", help="可选：只更新指定容器；不填则处理所有已关注容器")
    p_upd.add_argument("--dry-run", action="store_true", help="演练模式，不实际修改容器")
    p_upd.add_argument("--json", action="store_true")
    p_upd.set_defaults(func=cmd_update)

    p_rules = sub.add_parser("rules", help="管理镜像匹配规则")
    rs = p_rules.add_subparsers(dest="rules_cmd", required=True)
    p_rl = rs.add_parser("list", help="列出规则")
    p_rl.add_argument("--json", action="store_true")
    p_ra = rs.add_parser("add", help="添加规则")
    p_ra.add_argument("pattern", help="匹配模式，如 nginx:*、ghcr.io/user/*")
    p_ra.add_argument("--action", choices=["watch", "ignore"], default="watch")
    p_ra.add_argument("--mode", choices=["auto", "notify"], default="auto")
    p_ra.add_argument("--note", default="")
    p_rr = rs.add_parser("rm", help="删除规则")
    p_rr.add_argument("rule_id", type=int)
    p_rules.set_defaults(func=cmd_rules)

    p_hist = sub.add_parser("history", help="查看更新历史")
    p_hist.add_argument("--limit", type=int, default=30)
    p_hist.add_argument("--container", default=None)
    p_hist.add_argument("--json", action="store_true")
    p_hist.set_defaults(func=cmd_history)

    p_prune = sub.add_parser("prune", help="清理悬空镜像")
    p_prune.set_defaults(func=cmd_prune)

    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    _setup_logging(args.verbose)
    try:
        return int(args.func(args))
    except DockerAPIError as exc:
        print(f"错误: {exc}", file=sys.stderr)
        return 1
    except Exception as exc:
        print(f"错误: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
