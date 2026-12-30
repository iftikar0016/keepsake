#!/usr/bin/env bash
# The rounds of one or more results files (cut.sh writes them) as a table: how many went well, for how long callers heard
# nothing, and how much the judges looked at. "Silent" is until any caller hears again; "one caller" is the longest that a
# single one waited, which older rounds did not note.
#
#   table.sh results/FILE.jsonl...
set -Eeuo pipefail
jq -rs '
  def at($share): sort | .[((length - 1) * $share) | round];
  def s: if . == null then "-" else (. * 100 | round) / 100 | tostring + " s" end;
  def many: tostring | [match("(\\d{1,3})(?=(\\d{3})*$)"; "g").string] | join(",");
  {monitor: "The monitor is killed", freeze: "The monitor freezes for 4 s and wakes again", split: "Its server is cut off from the other two for 12 s, and lives on", one: "Its server goes down", both: "Its server goes down, and then the next one", stuck: "Its server goes down, and the next one in line cannot start any machine", attempt: "Its server goes down while something is attempted in both machines, for 4 s", all: "All three servers go down at once", everything: "All three go down, and the one with the pool and the public addresses", restart: "Nothing goes down: virtax itself is started again, on one server after the other", move: "Both machines are moved to other servers", moving: "It is moved, and one of the two servers goes down in the same half second", drain: "Its server is drained, and goes down as soon as it is", heal: "One server is gone for good, another keeper takes its place, and then the server it runs on goes down"} as $names
  | "| | Rounds | Well | Silent for: half | 19 of 20 | At most | One caller at most | Answers checked | Commits checked |", "|---|---|---|---|---|---|---|---|---|",
  (group_by(.how) | sort_by(["restart", "move", "moving", "drain", "monitor", "freeze", "split", "one", "both", "stuck", "heal", "attempt", "all", "everything"] as $order | .[0].how as $how | $order | index($how)) | .[]
    # Of the first machine also those count who only listen; the bank counts where its server was hit too.
    | def bank_hit: ([.how] | inside(["all", "everything", "move", "drain", "attempt", "restart"])) or (.how == "both" and .bank_from != .to) or ((.how == "one" or .how == "split" or .how == "stuck") and .bank_from == .from);
      [.[] | .memory.longest_silence_s // empty, (.memory.longest_deaf_s // empty), (select(bank_hit) | .bank.longest_silence_s // empty)] as $silent
    | [.[] | .memory.longest_wait_s // empty, (select(bank_hit) | .bank.longest_wait_s // empty)] as $waited
    | "| \($names[.[0].how]) | \(length) | \(map(select(.failed == 0)) | length) | \($silent | at(0.5) | s) | \($silent | at(0.95) | s) | \($silent | at(1) | s) | \($waited | max | s) | \(map(.memory.answers // 0) | add | many) | \(map(.bank.commits // 0) | add | many) |")' "$@"
