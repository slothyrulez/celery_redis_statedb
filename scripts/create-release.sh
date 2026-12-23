#!/bin/bash
# Script to create a GitHub release from CHANGELOG.md
# Usage: ./scripts/create-release.sh v0.2.0

set -e

VERSION=${1}
if [ -z "$VERSION" ]; then
    echo "Usage: $0 <version>"
    echo "Example: $0 v0.2.0"
    exit 1
fi

# Remove 'v' prefix for version number
VERSION_NUMBER=${VERSION#v}

# Check if gh CLI is installed
if ! command -v gh &> /dev/null; then
    echo "Error: GitHub CLI (gh) is not installed"
    echo "Install from: https://github.com/cli/cli#installation"
    exit 1
fi

# Only release what is on origin/main
git fetch --quiet origin main
if [ "$(git branch --show-current)" != "main" ] || [ "$(git rev-parse HEAD)" != "$(git rev-parse origin/main)" ]; then
    echo "Error: Releases must be made from main, in sync with origin/main"
    exit 1
fi

# Extract release notes from CHANGELOG.md
echo "Extracting release notes from CHANGELOG.md..."
RELEASE_NOTES=$(sed -n "/## \[$VERSION_NUMBER\]/,/## \[/p" CHANGELOG.md | sed '$d' | tail -n +2)

if [ -z "$RELEASE_NOTES" ]; then
    echo "Error: Could not find release notes for version $VERSION_NUMBER in CHANGELOG.md"
    exit 1
fi

# Check if tag exists
if ! git rev-parse "$VERSION" >/dev/null 2>&1; then
    echo "Tag $VERSION does not exist. Creating it..."
    git tag -a "$VERSION" -m "Release $VERSION"
    echo "Pushing tag to origin..."
    git push origin "$VERSION"
fi

# Create the release
echo "Creating GitHub release $VERSION..."
echo "$RELEASE_NOTES" | gh release create "$VERSION" \
    --title "$VERSION" \
    --notes-file -

echo "Release created successfully!"
echo "View at: https://github.com/slothyrulez/celery_redis_statedb/releases/tag/$VERSION"
