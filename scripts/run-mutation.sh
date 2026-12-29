#!/usr/bin/env bash
# Runs Infection mutation testing against the fast `unit` testsuite.
#
# Two modes:
#   * Full run (default): mutates all unit-covered code in src/ and enforces the strict MSI gate (default
#     90%; the suite currently scores ~94%). This is the CI quality gate. Slow (about 50 minutes on CI); the
#     ~90% gate leaves headroom for the small run-to-run variance from async mutants near the time budget.
#     Also fails when more than INFECTION_MAX_SKIPPED percent of the mutants were skipped as over the time
#     budget: they were not tested, and the score leaves them out.
#   * Diff run (INFECTION_DIFF_BASE set): mutates only the lines changed vs the given base ref
#     (--git-diff-lines). Fast — handy locally to check just your changes before pushing. Passes cleanly
#     when a change touches no src/ lines (--ignore-msi-with-no-mutations). Reads infection-diff.json5,
#     whose time budget is long enough for every mutant, and fails when Infection skipped one all the same:
#     a skipped mutant was not tested.
#
# Why unit-only: the `integration` suite needs a live dockerized NATS server, far too slow to re-run per
# mutant. Infection mutates only covered code by default, so code that only the integration suite reaches is
# not mutated here and does not dilute the score. No Docker needed.
#
# Env (all overridable):
#   INFECTION_MIN_MSI          overall MSI floor (killed / total mutants). Build fails below it.
#   INFECTION_MIN_COVERED_MSI  covered-code MSI floor (killed / covered mutants). Build fails below it.
#   INFECTION_MAX_SKIPPED      full run only: how many mutants may be skipped, in percent of all mutants
#                              (default: 15). Build fails above it. The diff run allows none.
#   INFECTION_DIFF_BASE        git ref to diff against; when set, only changed lines are mutated.
#   INFECTION_THREADS          parallel workers (default: 16, also on a machine with fewer cores: the tests
#                              spend most of their time waiting on timers, not on the CPU).
#
# Usage:
#   composer infection                                   # full baseline run
#   INFECTION_DIFF_BASE=origin/main composer infection   # strict gate on changed lines
#
# Requires a coverage driver (Xdebug or PCOV); this script forces XDEBUG_MODE=coverage.
set -uo pipefail

root_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$root_dir"

# Infection is not in require-dev (it requires PHP 8.3+, while the library still supports PHP 8.2), so it
# may not be installed. Give a clear hint instead of a bare "command not found".
if [ ! -x vendor/bin/infection ]; then
  echo "Infection is not installed. Mutation testing requires PHP 8.3+ and Infection, which is intentionally"
  echo "not in require-dev (so the library stays installable on PHP 8.2). Install it with:"
  echo "  composer require --dev infection/infection:^0.35.9"
  exit 1
fi

min_msi="${INFECTION_MIN_MSI:-90}"
min_covered_msi="${INFECTION_MIN_COVERED_MSI:-90}"
max_skipped="${INFECTION_MAX_SKIPPED:-15}"
threads="${INFECTION_THREADS:-16}"
diff_base="${INFECTION_DIFF_BASE:-}"

args=(
  --threads="$threads"
  --test-framework-options="--testsuite=unit"
  --min-msi="$min_msi"
  --min-covered-msi="$min_covered_msi"
  --only-covering-test-cases
  --no-progress
)

if [ -n "$diff_base" ]; then
  echo "[mutation] diff mode: mutating only lines changed vs ${diff_base}"
  args+=(--configuration=infection-diff.json5 --git-diff-lines --git-diff-base="$diff_base" --ignore-msi-with-no-mutations)
else
  echo "[mutation] full mode: mutating all unit-covered code in src/"
fi

export XDEBUG_MODE=coverage

# Infection writes no report when there is nothing to mutate or the first test run fails, so a summary left
# by an earlier run must not be read as this run's.
summary=build/infection/summary.log
rm -f "$summary"
vendor/bin/infection "${args[@]}" "$@"
status=$?

skipped="$(sed -n 's/^Skipped: //p' "$summary" 2>/dev/null)"
total="$(sed -n 's/^Total: //p' "$summary" 2>/dev/null)"
failed=0

if [ -n "$diff_base" ]; then
  # Changed lines: every skipped mutant is one too many. No report is fine here, a change can have no mutants.
  if [ "${skipped:-0}" -gt 0 ]; then
    failed=1
    {
      echo "[mutation] mutants skipped as over the time budget: ${skipped}. This run says nothing about them:"
      awk '/^[A-Z].* mutants:$/ { listed = ($0 == "Skipped mutants:") } listed && /^[0-9]+\) /' build/infection/infection.log
    } >&2
  fi
elif [ -z "$skipped" ]; then
  # Without the number a pass would say nothing about the skipped mutants. A failed run has said why already.
  failed=1
  if [ "$status" -eq 0 ]; then
    echo "[mutation] Infection passed, but ${summary} does not say how many mutants it skipped." >&2
  fi
elif ! awk -v skipped="$skipped" -v total="$total" -v max="$max_skipped" \
  'BEGIN { exit (skipped * 100 > max * total) }'; then
  failed=1
  {
    echo "[mutation] mutants skipped as over the time budget: ${skipped} of ${total}, more than the limit of" \
      "${max_skipped}% (INFECTION_MAX_SKIPPED). The score says nothing about them."
    echo "[mutation] build/infection/infection.log lists them under \"Skipped mutants:\"."
  } >&2
fi

if [ "$status" -eq 0 ]; then
  status=$failed
fi
exit "$status"
