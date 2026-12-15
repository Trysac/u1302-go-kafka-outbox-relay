# go-kafka-outbox-relay

[![Go Reference](https://pkg.go.dev/badge/github.com/Trysac/u1302-go-kafka-outbox-relay.svg)](https://pkg.go.dev/github.com/Trysac/u1302-go-kafka-outbox-relay)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)
[![CI](https://github.com/Trysac/u1302-go-kafka-outbox-relay/actions/workflows/ci.yml/badge.svg)](https://github.com/Trysac/u1302-go-kafka-outbox-relay/actions/workflows/ci.yml)

Transactional outbox relay from PostgreSQL to Kafka with idempotency, per-aggregate ordering, retries and Prometheus metrics

## Problem

Describe in two or three sentences the concrete problem this utility solves, who hits it, and what
they do today without it. Replace this paragraph when the first real feature lands.

## Install

```sh
go get github.com/Trysac/u1302-go-kafka-outbox-relay
```

Requires Go 1.23 or newer. No dependencies outside the standard library.

## Usage

```go
package main

import (
	"errors"
	"fmt"

	"github.com/Trysac/u1302-go-kafka-outbox-relay"
)

func main() {
	// Normalize trims surrounding whitespace and lower-cases the text.
	out, _ := gokafkaoutboxrelay.Normalize("  Hello World ")
	fmt.Println(out) // -> "hello world"

	// Blank input is rejected explicitly instead of returning an empty string.
	if _, err := gokafkaoutboxrelay.Normalize("   "); errors.Is(err, gokafkaoutboxrelay.ErrBlank) {
		fmt.Println("rejected:", err)
	}
}
```

## Documentation

- [Architecture](docs/ARCHITECTURE.md) and [decisions](docs/decisions/)
- [Testing](docs/TESTING.md) and [security](docs/SECURITY.md)
- [Project record](docs/PROJECT.md) and [stack](docs/STACK.md)
- [Changelog](CHANGELOG.md) and [contributing guide](CONTRIBUTING.md)

## License

[MIT](LICENSE) (c) 2026 Miguel Gomez
