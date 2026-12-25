// Package migrations embeds the PostgreSQL schema migrations for Spindle.
package migrations

import "embed"

// FS contains every *.sql migration file, applied in lexical filename order.
//
//go:embed *.sql
var FS embed.FS
