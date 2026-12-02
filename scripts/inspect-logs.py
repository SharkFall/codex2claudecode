#!/usr/bin/env python3
# Inspect codex2claudecode request logs and flag turns that failed to deliver a tool the
# upstream emitted, or a server-side web_search that closed the turn with no answer.
#
# Read-only. The runtime keeps only the most recent 100 detail files.
# Usage:
#   python3 scripts/inspect-logs.py [N] [DETAIL_DIR]
#     N           how many most-recent entries to scan (default 50)
#     DETAIL_DIR  request-log-details directory
#                 (default: $C2CC_LOG_DIR or ~/.codex2claudecode/request-log-details)
import glob, json, os, re, sys

DEFAULT_DIR = os.environ.get("C2CC_LOG_DIR") or os.path.expanduser("~/.codex2claudecode/request-log-details")


def inbound_summary(body):
    text, stop, client_tool, server_web_search = [], None, False, False
    for line in body.split("\n"):
        line = line.strip()
        if not line.startswith("data:"):
            continue
        payload = line[5:].strip()
        if not payload or payload == "[DONE]":
            continue
        try:
            ev = json.loads(payload)
        except Exception:
            continue
        kind = ev.get("type")
        delta = ev.get("delta") or {}
        if kind == "content_block_delta" and delta.get("type") == "text_delta":
            text.append(delta.get("text", ""))
        if kind == "content_block_start":
            block = ev.get("content_block") or {}
            if block.get("type") == "tool_use":
                client_tool = True
            if block.get("type") == "server_tool_use" and block.get("name") == "web_search":
                server_web_search = True
        if kind == "message_delta":
            reason = (ev.get("delta") or {}).get("stop_reason")
            if reason:
                stop = reason
    return "".join(text), stop, client_tool, server_web_search


def upstream_summary(raw):
    stops = re.findall(r'"stopReason"\s*:\s*"([A-Za-z_]+)"', raw)
    names = re.findall(r'"name"\s*:\s*"([^"]+)"\s*,\s*"toolUseId"', raw)
    return (stops[-1] if stops else None), sorted(set(names))


def parse_args(argv):
    count, directory = 50, DEFAULT_DIR
    for arg in argv:
        if arg.isdigit():
            count = int(arg)
        else:
            directory = os.path.expanduser(arg)
    return count, directory


def main():
    count, directory = parse_args(sys.argv[1:])
    files = sorted(glob.glob(os.path.join(directory, "*.json")), key=os.path.getmtime)[-count:]
    if not files:
        print("no detail files under", directory)
        return
    for path in files:
        try:
            entry = json.load(open(path))
        except Exception as error:
            print("skip", os.path.basename(path), error)
            continue
        proxy = entry.get("proxy") or {}
        text, stop, client_tool, server_web_search = inbound_summary(entry.get("responseBody") or "")
        up_stop, up_names = upstream_summary(proxy.get("responseBody") or "")
        flags = []
        if up_stop == "TOOL_USE" and not client_tool and not server_web_search:
            flags.append("DROPPED TOOL")
        if server_web_search and stop == "end_turn" and not client_tool:
            flags.append("WEB_SEARCH -> end_turn (no answer)")
        tag = ("  <== " + "; ".join(flags)) if flags else ""
        print("%s | %s | dur=%sms | in_stop=%s client_tool=%s web_search=%s | up_stop=%s up_tools=%s%s" % (
            os.path.basename(path), entry.get("model"), entry.get("durationMs"),
            stop, client_tool, server_web_search, up_stop, ",".join(up_names) or "-", tag))
        if flags:
            print("     preface:", repr(text[:100]))


if __name__ == "__main__":
    main()
