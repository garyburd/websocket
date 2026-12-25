#!/usr/bin/env bash
# Compute the pseudo-version of the latest commit and ask pkg.go.dev /
# the module proxy to fetch (and index) it.
set -euo pipefail

cd "$(dirname "$0")"

module="github.com/garyburd/websocket"

# Build the pseudo-version: v0.0.0-<UTC commit time>-<12-char hash>.
hash=$(git rev-parse --short=12 HEAD)
ts=$(TZ=UTC git show -s --date=format-local:'%Y%m%d%H%M%S' --format=%cd HEAD)
version="v0.0.0-${ts}-${hash}"

echo "module:  $module"
echo "version: $version"

# Escape uppercase letters in the module path for proxy requests
# (A-Z -> !a..!z), as required by the Go module proxy protocol.
escaped=$(printf '%s' "$module" | sed -E 's/([A-Z])/!\L\1/g')

# Asking the proxy for the .info triggers it to fetch and cache the version,
# which is what makes pkg.go.dev index it.
echo "Requesting from module proxy..."
curl -fsS "https://proxy.golang.org/${escaped}/@v/${version}.info" && echo

# Warm the pkg.go.dev page. pkg.go.dev indexes asynchronously after the proxy
# fetch above, so a 404 right away is normal; poll until it goes live.
echo "Warming pkg.go.dev page (this can take a minute)..."
url="https://pkg.go.dev/${module}@${version}"
for i in $(seq 1 12); do
	code=$(curl -sS -o /dev/null -w '%{http_code}' "$url")
	echo "  attempt $i: HTTP $code"
	[ "$code" = "200" ] && break
	sleep 5
done

echo "Done: $url"
