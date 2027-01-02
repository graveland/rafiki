---
name: systematic-debugging
description: Use when a bug, test failure or unexpected behaviour has no evident cause yet, when a test is flaky, or when a fix you already tried did not work. Finds the root cause before changing code.
---

# Systematic debugging

**Do not propose a fix until you can say what the root cause is and what
evidence shows it.** A change that makes a symptom disappear without an
explanation is not a fix.

If the cause is already evident (a typo, a compile error that names its line),
fix it and verify. The phases below are for everything else.

## 1. Find the root cause

- **Read the whole error**: message, stack trace, line numbers, and the
  warnings before it. Get unfiltered output; a wrapper that compacts it can hide
  the line you need.
- **Reproduce it.** Find the exact steps and whether it fails every time. If you
  cannot reproduce it, gather more data instead of guessing.
- **Check what changed**: the diff, recent commits, dependencies, config,
  environment.
- **With several components, find the failing boundary first.** Log what enters
  and leaves each one, run once, and read where the data goes wrong. Then
  investigate only that component. Log whether a secret is set, never its value.
- **Trace a bad value backward.** Start where the error appears and ask what
  called this with that value. Repeat until you reach the place that produced
  it, and fix it there. When reading is not enough, log the value, the working
  directory and a stack trace just before the failing operation.

## 2. Compare with something that works

Find similar working code in the same codebase, or the reference you are
following, and read it completely. List every difference, including the ones
that seem too small to matter.

## 3. Test one hypothesis

Write it down: "X is the cause, because Y". Make the smallest change or
measurement that could prove it wrong, one variable at a time. If it was wrong,
undo the change before you form the next hypothesis. When you do not understand
something, say so.

## 4. Fix it

1. Write a test that fails because of the bug, and watch it fail. If no
   automated test is possible, keep a script that reproduces it.
2. Make one change, at the root cause, with no unrelated cleanup.
3. Run the new test and the surrounding suite, and read the output before you
   say it is fixed.

**After three failed fixes, stop.** If each fix uncovers a new problem somewhere
else, the design is probably wrong. Report what you tried and what each attempt
showed, and discuss the design with your human partner, or with the agent that
spawned you, before a fourth.

## Flaky tests

A fixed sleep is a guess about timing. Wait for the condition the test needs:
poll about every 10 ms, read fresh state on each pass, and give up at a deadline
with an error that names the condition. Use a fixed delay only when timing is
what you are testing, with a comment that says where the number comes from.

If a test fails only alongside others, bisect the set to find the test that
leaves state behind.

## When the cause is outside the code

Call a failure environmental only when evidence points there. Then record what
you ruled out, handle the failure explicitly (a retry, a timeout, a clear
error), and log enough to diagnose the next one.

---

Adapted from the `systematic-debugging` skill of Superpowers, Copyright (c) 2025
Jesse Vincent, MIT License. The license text is in rafiki's `NOTICE` file.
