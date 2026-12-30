// Package migrations embeds forward-only SQL migrations for the Crocodile
// execution state machine (phase 5).
package migrations

import "embed"

// FS contains all versioned SQL migration files in this directory.
//
//go:embed *.sql
var FS embed.FS
