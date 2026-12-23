# How I used AI

- **What I asked for:** I asked Claude Code to challenge the design before any code, and then to build it in small steps. I approved the plan of each step first.
- **Second chat:** I used a separate Claude chat to prepare the first CLAUDE.md, the design draft and the base prompts, and to understand and decide on each plan. That transcript is not included because it contains personal data.
- **Where it was wrong (design):** the first draft released items on deploy while their API calls were still running. This could repeat calls and pass the limit of 200. The review found it before we wrote code.
- **Where it was wrong (tests):** the test for the API limit still passed when the limit was removed. Claude Code found this by breaking the code on purpose, and rewrote the test.
- **What was checked:** I reviewed and approved the plan and the result of each step before its commit. At the end, I asked Claude Code to test the README in a clean clone: all 79 tests passed. It also stopped the demo with `kill -9` in the middle and started it again: it continued run demo-1, recovered 19 items and ended as `completed` (998 succeeded, 2 failed with `bad_input`).

## Files

- `CLAUDE.md`: the rules and the design that I gave to Claude Code.
- `transcripts/01-design-review-and-build.txt`: design review and implementation.
