module github.com/polymorfa/hypermeow

go 1.26.0

toolchain go1.27.2

retract (
	v0.1.1 // Retraction carrier only; use @main.
	v0.1.0 // Published accidentally; use @main.
	v0.0.0 // Historical initial tag; use @main.
)

require (
	github.com/beeper/argo-go v1.1.2
	github.com/cloudflare/circl v1.6.5
	github.com/coder/websocket v1.8.15
	github.com/google/uuid v1.6.0
	github.com/lib/pq v1.12.3
	github.com/mattn/go-sqlite3 v1.14.52
	github.com/polymorfa/libsignal-protocol-go v0.2.3-0.20261204115741-f1acc0eb51ba
	github.com/rs/zerolog v1.35.1
	go.mau.fi/util v0.11.0
	go.mau.fi/whatsmeow v0.0.0-20260929112325-8b41cfe6d9c4
	golang.org/x/crypto v0.58.0
	golang.org/x/net v0.61.0
	golang.org/x/sync v0.24.0
	google.golang.org/protobuf v1.36.12
)

require (
	filippo.io/edwards25519 v1.2.0 // indirect
	github.com/elliotchance/orderedmap/v3 v3.1.0 // indirect
	github.com/mattn/go-colorable v0.1.14 // indirect
	github.com/mattn/go-isatty v0.0.20 // indirect
	github.com/petermattis/goid v0.0.0-20260918085751-abfca077860b // indirect
	github.com/vektah/gqlparser/v2 v2.5.27 // indirect
	golang.org/x/exp v0.0.0-20261014143641-f0251eb4aa3e // indirect
	golang.org/x/sys v0.49.0 // indirect
	golang.org/x/text v0.43.0 // indirect
)
