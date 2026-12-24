#!/usr/bin/env bash
# Keep one GitHub issue per CI schedule in step with that schedule's latest run.
#
#   tools/ci/report-schedule.sh SCHEDULE      # e.g. "nightly"; part of the issue title
#
#   run failed, no open issue   open one (or reopen the last one), assigned to the repository owner
#   run failed, issue open      rewrite its text to the latest run, which notifies nobody
#   run passed, issue open      close every open one with a link to the passing run
#   run passed, no open issue   nothing
#   re-run of an older run      nothing, whatever it found
#
# A run passes only if no job failed and at least one succeeded. The issue body records the last run
# acted on (`<!-- run:ID -->`), and a re-run (attempt 2 or later) of an older run than that changes
# nothing. A newer run that recorded nothing (it passed with no issue open) is not seen. A first
# attempt always acts, so a wrong number in an issue body cannot silence the schedule.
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
for name in GH_REPO NEEDS GITHUB_RUN_ID GITHUB_RUN_ATTEMPT GITHUB_SERVER_URL GITHUB_SHA; do
    [[ -n "${!name:-}" ]] || die "$name is not set (this script runs in the CI 'report' job)"
done
[[ "$GITHUB_RUN_ID" =~ ^[1-9][0-9]*$ ]] || die "GITHUB_RUN_ID is not a run number: $GITHUB_RUN_ID"
[[ "$GITHUB_RUN_ATTEMPT" =~ ^[1-9][0-9]*$ ]] \
    || die "GITHUB_RUN_ATTEMPT is not an attempt number: $GITHUB_RUN_ATTEMPT"
readonly RUN_URL="$GITHUB_SERVER_URL/$GH_REPO/actions/runs/$GITHUB_RUN_ID"
readonly MARKER="<!-- run:$GITHUB_RUN_ID -->"
readonly RETRY="re-run the 'report' job of $RUN_URL"

# The verdict comes from the job results GitHub handed to this job.
failed_needs="$(jq -r 'to_entries[]
    | select(.value.result != "success" and .value.result != "skipped")
    | "- \(.key): \(.value.result)"' <<<"$NEEDS")" || die "cannot parse NEEDS: $NEEDS"
if [[ -z "$failed_needs" ]]; then
    succeeded="$(jq -r '[.[] | select(.result == "success")] | length' <<<"$NEEDS")" \
        || die "cannot parse NEEDS: $NEEDS"
    [[ "$succeeded" =~ ^[1-9][0-9]*$ ]] \
        || die "no job of this run succeeded or failed, so it proves nothing and no issue was changed;" \
            "check the job conditions in .github/workflows/ci.yml (NEEDS: $NEEDS)"
fi

listing="$(gh issue list --label "$LABEL" --state all --limit 100 --json number,title,state,body)" \
    || die "cannot list the issues labelled '$LABEL'; $RETRY"
# This schedule's issues, newest first.
mine="$(jq -c --arg title "$TITLE" '[.[] | select(.title == $title)] | sort_by(.number) | reverse' \
    <<<"$listing")" || die "cannot parse the issue list; $RETRY"
if (( GITHUB_RUN_ATTEMPT > 1 )); then
    # The newest run any of them records, or 0.
    recorded="$(jq -r '[.[].body // "" | scan("<!-- run:([0-9]+) -->") | .[] | tonumber] | max // 0' \
        <<<"$mine")" || die "cannot read the run recorded in the issues; $RETRY"
    if (( GITHUB_RUN_ID < recorded )); then
        echo "report-schedule.sh: OK - run $GITHUB_RUN_ID is older than run $recorded, already reported" \
            "for the $SCHEDULE schedule; nothing changed"
        exit 0
    fi
fi

if [[ -z "$failed_needs" ]]; then
    open="$(jq -r '.[] | select(.state == "OPEN") | .number' <<<"$mine")" \
        || die "cannot read the issue list; $RETRY"
    while read -r number; do
        [[ -n "$number" ]] || continue
        rest="$(jq -r --argjson number "$number" \
            '.[] | select(.number == $number) | .body // "" | gsub("<!-- run:[0-9]+ -->\r?\n?"; "")' \
            <<<"$mine")" || die "cannot read the text of issue #$number; $RETRY"
        # Recorded before closing: a failure in between leaves the issue open for the re-run.
        gh issue edit "$number" --body "$MARKER"$'\n'"$rest" </dev/null \
            || die "cannot record this run on issue #$number; $RETRY"
        gh issue close "$number" --comment "Passed again: $RUN_URL" </dev/null \
            || die "cannot close issue #$number; $RETRY"
    done <<<"$open"
    echo "report-schedule.sh: OK - the $SCHEDULE run passed"
    exit 0
fi

# "NUMBER STATE" of the issue to act on: the newest open one, else the newest; or empty.
issue="$(jq -r 'map(select(.state == "OPEN"))[0] // .[0] // empty | "\(.number) \(.state)"' \
    <<<"$mine")" || die "cannot read the issue list; $RETRY"
read -r number state <<<"$issue"

# NEEDS has one entry per job, not per matrix leg; the API names the leg ("fuzz grammar") and links
# its log. Failing to get that detail must not lose the report.
details="$(gh api --paginate "repos/$GH_REPO/actions/runs/$GITHUB_RUN_ID/jobs?per_page=100" --jq \
    '.jobs[] | select(.conclusion != null and .conclusion != "success" and .conclusion != "skipped")
     | "- [\(.name)](\(.html_url)): \(.conclusion)"')" \
    || { echo "::warning::cannot list the jobs of run $GITHUB_RUN_ID; reporting job results only"; details=""; }

body="$MARKER
The latest $SCHEDULE run failed: $RUN_URL (commit $GITHUB_SHA, $(date -u +%Y-%m-%dT%H:%MZ)).

${details:-$failed_needs}

While this issue is open, further failures only rewrite this text. The next passing run closes it.
(Written by \`tools/ci/report-schedule.sh\`.)"

case "$state" in
    OPEN)
        gh issue edit "$number" --body "$body" || die "cannot update issue #$number; $RETRY"
        ;;
    CLOSED)
        gh issue edit "$number" --body "$body" || die "cannot update issue #$number; $RETRY"
        gh issue reopen "$number" --comment "Failing again: $RUN_URL" \
            || die "cannot reopen issue #$number; $RETRY"
        ;;
    "")
        gh label create "$LABEL" --force --color B60205 \
            --description "A scheduled CI run is failing (managed by tools/ci/report-schedule.sh)" \
            || die "cannot create the label '$LABEL'; $RETRY"
        url="$(gh issue create --title "$TITLE" --label "$LABEL" --body "$body")" \
            || die "cannot open the issue for the failed run; $RETRY"
        # A step of its own: an organisation cannot be assigned, and that must not lose the issue.
        gh issue edit "$url" --add-assignee "${GH_REPO%%/*}" \
            || echo "::warning::cannot assign $url to ${GH_REPO%%/*}; assign it by hand"
        ;;
    *) die "unexpected state '$state' of issue #$number" ;;
esac
echo "report-schedule.sh: OK - the $SCHEDULE run failed; the issue is up to date"
