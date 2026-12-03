#!/bin/bash
# Guard against accidentally committing .env files that may contain secrets.
# Handbook template (templates/scripts/block-env-files.sh): copy unchanged.
#
# Blocks any staged file whose name matches the .env pattern, with the
# exception of .env files that end in .example (safe templates).
#
# Allowed:  .env.example, .env.local.example, any.env.example
# Blocked:  .env, .env.fly, .env.local, .env.production, server/.env, etc.

echo "Checking for .env files..."

blocked=$(git diff --cached --name-only | grep -E '(^|/)\.[^/]*env[^/]*$' | grep -v '\.example$')

if [ -n "$blocked" ]; then
    echo "Error: Blocked .env files staged for commit:"
    echo "$blocked" | sed 's/^/  /'
    echo ""
    echo "Files matching .env* are not allowed in version control unless they"
    echo "end with .example. Remove them from staging with:"
    echo ""
    echo "  git restore --staged <file>"
    exit 1
fi

echo "No .env files found."
exit 0
