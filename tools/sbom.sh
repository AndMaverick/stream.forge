#!/usr/bin/env bash
# Generates sbom.cdx.json (CycloneDX 1.5) from go.mod and the Go toolchain in use.
# The module has no third-party dependencies, so the only component is the Go
# standard library compiled into the binaries. The script fails if go.mod gains a
# dependency, because then this inventory would be incomplete.
set -eu
cd "$(dirname "$0")/.."
if grep -q '^require' go.mod; then echo "go.mod has dependencies; extend tools/sbom.sh" >&2; exit 1; fi
gov=$(go env GOVERSION)
commit=$(git rev-parse --short HEAD 2>/dev/null || echo unknown)
serial=$(cat /proc/sys/kernel/random/uuid 2>/dev/null || echo 00000000-0000-0000-0000-000000000000)
cat > sbom.cdx.json <<JSON
{
  "bomFormat": "CycloneDX",
  "specVersion": "1.5",
  "serialNumber": "urn:uuid:${serial}",
  "version": 1,
  "metadata": {
    "timestamp": "$(date -u +%FT%TZ)",
    "tools": [{"name": "tools/sbom.sh"}],
    "component": {
      "type": "application",
      "bom-ref": "streamforge",
      "name": "streamforge",
      "version": "${commit}",
      "description": "stream.forge distributed event streaming platform: streamforged, sfctl and libraries",
      "licenses": [{"license": {"name": "Proprietary, all rights reserved (see LICENSE)"}}],
      "supplier": {"name": "AndMaverick LLC"}
    }
  },
  "components": [
    {
      "type": "library",
      "bom-ref": "go-stdlib",
      "name": "go-standard-library",
      "version": "${gov}",
      "description": "Go standard library compiled into every binary; the Go toolchain is the only external build input",
      "licenses": [{"license": {"id": "BSD-3-Clause"}}],
      "purl": "pkg:golang/std@${gov#go}",
      "externalReferences": [{"type": "website", "url": "https://go.dev"}]
    }
  ],
  "dependencies": [
    {"ref": "streamforge", "dependsOn": ["go-stdlib"]},
    {"ref": "go-stdlib", "dependsOn": []}
  ]
}
JSON
echo "wrote sbom.cdx.json"
