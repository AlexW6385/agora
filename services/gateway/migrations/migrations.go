// Package migrations embeds the gateway's identity schema.
package migrations

import "embed"

//go:embed *.sql
var FS embed.FS
