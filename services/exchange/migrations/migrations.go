// Package migrations embeds the exchange schema.
package migrations

import "embed"

//go:embed *.sql
var FS embed.FS
