#!/usr/bin/env bash
# The rounds of one or more results files (cut.sh writes them) as a table: how many went well, for how long callers heard
# nothing, and how much the judges looked at.
#
#   table.sh results/FILE.jsonl...
set -Eeuo pipefail
jq -rs '
  def at($share): sort | .[((length - 1) * $share) | round];
  def s: (. * 100 | round) / 100 | tostring + " s";
  def many: tostring | [match("(\\d{1,3})(?=(\\d{3})*$)"; "g").string] | join(",");
  {monitor: "The monitor is killed", freeze: "The monitor freezes for 4 s and wakes again", split: "Its server is cut off from the other two for 12 s, and lives on", one: "Its server goes down", both: "Its server goes down, and then the next one", all: "All three servers go down at once"} as $names
  | "| | Rounds | Well | Silent for: half | 19 of 20 | At most | Answers checked | Commits checked |", "|---|---|---|---|---|---|---|---|",
  (group_by(.how) | sort_by(["monitor", "freeze", "split", "one", "both", "all"] as $order | .[0].how as $how | $order | index($how)) | .[]
    # Both machines count, and of the first one also those who only listen.
    | [.[] | .memory.longest_silence_s, (.memory.longest_deaf_s // empty), (select(.how != "monitor") | .bank.longest_silence_s)] as $silent
    | "| \($names[.[0].how]) | \(length) | \(map(select(.failed == 0)) | length) | \($silent | at(0.5) | s) | \($silent | at(0.95) | s) | \($silent | at(1) | s) | \(map(.memory.answers) | add | many) | \(map(.bank.commits) | add | many) |")' "$@"
