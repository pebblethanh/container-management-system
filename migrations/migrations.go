// Package migrations embeds every service's schema so a binary can migrate its
// own database at start.
package migrations

import "embed"

// FS holds one directory per database.
//
//go:embed users/*.sql orchestrator/*.sql containers/*.sql monitor/*.sql
var FS embed.FS
