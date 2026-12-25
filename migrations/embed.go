// Package migrations embeds the PostgreSQL schema migrations for Spindle.
package migrations

import "embed"

//go:embed *.sql
var FS embed.FS
