#!/usr/bin/env bash
set -eu

#
# This script build a CHANGELOG.md for a new release
#

# Print the number of the pull request that merged a commit into main.
# Squash merges have it in the subject. Otherwise ask GitHub, using the
# original commit for backports.
#
# Param: commit sha
#
pr_number() {
    local subject orig
    subject=$(git log -1 --format='%s' "${1}")
    if [[ "${subject}" =~ \(#([0-9]+)\)$ ]]; then
        echo "${BASH_REMATCH[1]}"
        return
    fi
    orig=$(git log -1 --format='%B' "${1}" | sed -nE 's/^\(cherry picked from commit ([0-9a-f]+)\)$/\1/p' | tail -1)
    gh api "repos/timescale/timescaledb/commits/${orig:-${1}}/pulls" \
        --jq '[.[] | select(.merged_at != null and .base.ref == "main")][0].number // empty' \
        2> /dev/null | grep -E '^[0-9]+$' || true
}

# Print the entries of one changelog section.
#
# Param: section title
# Param: commit trailer key
# Param: key used in .unreleased files
#
echo_changelog() {
    echo "${1}"
    {
        # Entries from commit trailers. The value is a list of issue numbers,
        # optionally followed by a description that replaces the commit subject.
        # Without issue numbers, or with "PR", the entry references the pull
        # request.
        # Skip commits already in CHANGELOG.md, such as backports released in
        # an earlier patch release.
        git log --no-merges --format='%H' "${RELEASE_PREVIOUS}..${RELEASE_BRANCH}" | while read -r sha; do
            subject=$(git log -1 --format='%s' "${sha}" | sed -E 's/[[:space:]]*\(#[0-9]+\)$//')
            git log -1 --format="%(trailers:key=${2},unfold)" "${sha}" | while IFS= read -r line; do
                [ -z "${line}" ] && continue
                value=$(sed -E 's/^[^:]*:[[:space:]]*//; s/^PR[[:space:]]*$//' <<< "${line}")
                case "${2}" in
                    Thanks|Setting)
                        entry="${value}"
                        text="${value}"
                        ;;
                    *)
                        issues=$(sed -E 's/^((#[0-9]+[[:space:]]*)*).*/\1/; s/[[:space:]]*$//' <<< "${value}")
                        text=$(sed -E 's/^(#[0-9]+[[:space:]]*)*//' <<< "${value}")
                        text="${text:-${subject}}"
                        if [ -z "${issues}" ] && ! grep -Fq -- "${text}" CHANGELOG.md; then
                            issues=$(pr_number "${sha}")
                            issues="${issues:+#${issues}}"
                        fi
                        entry="${issues:+${issues} }${text}"
                        ;;
                esac
                if [ -n "${text}" ] && ! grep -Fq -- "${text}" CHANGELOG.md; then
                    echo "${entry}"
                fi
            done
        done

        # Entries from .unreleased files left from before the switch to
        # commit trailers.
        if compgen -G '.unreleased/*' > /dev/null; then
            grep -ih "^${3}:" .unreleased/* | cut -d: -f2- | while IFS= read -r value; do
                text=$(sed -E 's/^[[:space:]]*(#[0-9]+[[:space:]]*)*//' <<< "${value}")
                if [ -n "${text}" ] && ! grep -Fq -- "${text}" CHANGELOG.md; then
                    echo "${value}"
                fi
            done
        fi
    } | sed -e 's/^[[:space:]]*//' -e '/^$/d' | sort -u | \
        sed -e 's/^/* /' -e 's!#\([0-9][0-9]*\)![#\1](https://github.com/timescale/timescaledb/pull/\1)!g'
    echo
}

# Build a delta of the GUCs between two releases
#
# Param: previous release
# Param: release branch
#
echo_gucs() {
    echo "**GUCs**"
    git diff ${1}..${2} src/guc.c | grep EXTOPTION | grep -o '"[^"]*"' | sed 's/^/* /' | sort | sed 's/"/`/g'
}

get_version_config_var() {
    grep "${1}" version.config | awk '{print $3}' | sed 's/-dev//'
}

RELEASE_NEXT=$(get_version_config_var '^version')
RELEASE_PREVIOUS=$(get_version_config_var '^previous_version')
RELEASE_BRANCH="${RELEASE_NEXT/%.[0-9]/.x}"

echo "Building CHANGELOG"
{
    echo "## ${RELEASE_NEXT} ($(date +"%Y-%m-%d"))"
    echo ""
    echo "This release contains performance improvements and bug fixes since the ${RELEASE_PREVIOUS} release. We recommend that you upgrade at the next available opportunity."
    echo ""
    echo "**Highlighted features in TimescaleDB v${RELEASE_NEXT}**"
    echo "* "
    echo ""
    if [[ "${RELEASE_NEXT}" == *.0 ]]; then
        echo_changelog '**Loader Changes**' 'Loader' 'Loader'
    fi
    echo_changelog '**Backward-Incompatible Changes**' 'Backward-Incompatible' 'Backward-Incompatible Change'
    echo_changelog '**Features**' 'Implements' 'Implements'
    echo_changelog '**Bugfixes**' 'Fixes' 'Fixes'
    echo_changelog '**New Settings**' 'Setting' 'Setting'
    echo_gucs $RELEASE_PREVIOUS $RELEASE_BRANCH
    echo "" 
    echo_changelog '**Thanks**' 'Thanks' 'Thanks'
} > CHANGELOG_next.md

RELEASE_NOTE_START=$(grep -n $RELEASE_PREVIOUS CHANGELOG.md | cut -d ':' -f 1 | head -1)
CHANGELOG_HEADER_LINES=$((RELEASE_NOTE_START - 1))

mv CHANGELOG.md CHANGELOG.md.tmp
head -n $CHANGELOG_HEADER_LINES CHANGELOG.md.tmp > CHANGELOG.md
cat CHANGELOG_next.md >> CHANGELOG.md
CHANGELOG_LENGTH=$(wc -l < CHANGELOG.md.tmp)
CHANGELOG_ENTRIES=$((CHANGELOG_LENGTH-CHANGELOG_HEADER_LINES))
tail -n "$CHANGELOG_ENTRIES" CHANGELOG.md.tmp >> CHANGELOG.md
rm -f CHANGELOG.md.tmp CHANGELOG_next.md

# Remove the .unreleased files left from before the switch to commit trailers
git rm -r -q --ignore-unmatch .unreleased

echo "done."
