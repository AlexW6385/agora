// Package migrations embeds the markets schema.
package migrations

import "embed"

//go:embed *.sql
var FS embed.FS
