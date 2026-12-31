#!/usr/bin/env python3
"""Runs inside a protected machine and writes the same memory over and over, as fast as it can.

    rewriter.py MEGABYTES [same]

Before it writes a megabyte again it looks at what is there. That has to be what it wrote last, to the byte: if a machine goes
on from a save that lacks a page, or has one of another moment, some megabyte is wrong. What it writes cannot be packed, or
packs well with "same". It keeps the last line of its account in /tmp/rewriter: how often it wrote all of it, and a number it
drew when it started. It ends when it finds something wrong, and says what.
"""
import os, sys

megabytes, same, part = int(sys.argv[1]), "same" in sys.argv, 1 << 20
born, what = os.urandom(6).hex(), [bytes([number + 1]) * part if same else os.urandom(part) for number in range(7)]
memory, account, turn = bytearray(megabytes * part), os.open("/tmp/rewriter", os.O_CREAT | os.O_TRUNC | os.O_WRONLY), 0
while True:
    for number in range(megabytes):
        at = number * part
        if turn and memory[at : at + part] != what[(turn - 1 + number) % 7]:
            found = [turn - 1 - back for back in range(7) if memory[at : at + part] == what[(turn - 1 - back + number) % 7]]
            pages = [page for page in range(256) if memory[at + page * 4096 : at + (page + 1) * 4096] != what[(turn - 1 + number) % 7][page * 4096 : (page + 1) * 4096]]
            os.pwrite(account, f"WRONG {born} turn {turn}, megabyte {number}: {len(pages)} pages, the first {pages[:1]}, all as of turn {found}\n".encode(), 0)
            sys.exit(1)
        memory[at : at + part] = what[(turn + number) % 7]
    turn += 1
    os.pwrite(account, f"{turn:012d} {born}\n".encode(), 0)
