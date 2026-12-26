package migrations

import "embed"

// FS embeds SQL migration files so binaries can migrate cleanly without external paths.
//
//go:embed *.sql
var FS embed.FS
