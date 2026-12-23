#!/usr/bin/env bash
# Keep one GitHub issue per CI schedule in step with that schedule's latest run.
#
#   tools/ci/report-schedule.sh SCHEDULE      # e.g. "nightly"; part of the issue title
#
#   run failed, no open issue   open one (or reopen the last one), assigned to the repository owner
#   run failed, issue open      rewrite its text to the latest run, which notifies nobody
#   run passed, issue open      close it with a link to the passing run
#   run passed, no open issue   nothing
#
# So a failure that repeats every night is one notification, not one per night. Issues are found by
# label and exact title: only someone with triage rights can set a label, so an issue filed by a
# stranger is never picked up.
#
# Needs `gh` and `jq`, a GH_TOKEN with `issues: write` and `actions: read`, and from the workflow:
#   GH_REPO  owner/name
#   NEEDS    toJSON(needs): the result of every job of the run
# plus the runner's own GITHUB_* variables.
set -euo pipefail

die() { echo "report-schedule.sh: error: $*" >&2; exit 1; }

[[ $# -eq 1 && -n "$1" ]] || die "usage: report-schedule.sh SCHEDULE"
readonly SCHEDULE="$1"
readonly LABEL="scheduled-ci"
readonly TITLE="Scheduled CI is failing: $SCHEDULE"
for name in GH_REPO NEEDS GITHUB_RUN_ID GITHUB_SERVER_URL GITHUB_SHA; do
    [[ -n "${!name:-}" ]] || die "$name is not set (this script runs in the CI 'report' job)"
done
readonly RUN_URL="$GITHUB_SERVER_URL/$GH_REPO/actions/runs/$GITHUB_RUN_ID"

# The verdict comes from the job results GitHub handed to this job.
failed_needs="$(jq -r 'to_entries[]
    | select(.value.result != "success" and .value.result != "skipped")
    | "- \(.key): \(.value.result)"' <<<"$NEEDS")" || die "cannot parse NEEDS: $NEEDS"

# "NUMBER STATE" of the newest issue for this schedule, or empty.
issue="$(gh issue list --label "$LABEL" --state all --limit 100 --json number,title,state \
    | jq -r --arg title "$TITLE" \
        '[.[] | select(.title == $title)] | max_by(.number) // empty | "\(.number) \(.state)"')"
read -r number state <<<"$issue"

if [[ -z "$failed_needs" ]]; then
    if [[ "$state" == "OPEN" ]]; then
        gh issue close "$number" --comment "Passed again: $RUN_URL"
    fi
    echo "report-schedule.sh: OK - the $SCHEDULE run passed"
    exit 0
fi

# NEEDS has one entry per job, not per matrix leg; the API names the leg ("fuzz grammar") and links
# its log. Failing to get that detail must not lose the report.
details="$(gh api --paginate "repos/$GH_REPO/actions/runs/$GITHUB_RUN_ID/jobs?per_page=100" --jq \
    '.jobs[] | select(.conclusion != null and .conclusion != "success" and .conclusion != "skipped")
     | "- [\(.name)](\(.html_url)): \(.conclusion)"')" \
    || { echo "::warning::cannot list the jobs of run $GITHUB_RUN_ID; reporting job results only"; details=""; }

body="The latest $SCHEDULE run failed: $RUN_URL (commit $GITHUB_SHA, $(date -u +%Y-%m-%dT%H:%MZ)).

${details:-$failed_needs}

While this issue is open, further failures only rewrite this text. The next passing run closes it.
(Written by \`tools/ci/report-schedule.sh\`.)"

case "$state" in
    OPEN)
        gh issue edit "$number" --body "$body"
        ;;
    CLOSED)
        gh issue edit "$number" --body "$body"
        gh issue reopen "$number" --comment "Failing again: $RUN_URL"
        ;;
    "")
        gh label create "$LABEL" --force --color B60205 \
            --description "A scheduled CI run is failing (managed by tools/ci/report-schedule.sh)"
        gh issue create --title "$TITLE" --label "$LABEL" --assignee "${GH_REPO%%/*}" --body "$body"
        ;;
    *) die "unexpected state '$state' of issue #$number" ;;
esac
echo "report-schedule.sh: OK - the $SCHEDULE run failed; the issue is up to date"
