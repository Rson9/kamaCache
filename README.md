# kamaCache

> A Go distributed in-memory cache library using Etcd for service discovery, gRPC for node communication and consistent hashing for key routing.

kamaCache routes cache keys to the responsible node via consistent hashing. Application code only interacts with `Group` and does not need to handle node selection or remote calls.

> [!NOTE]
> Current version: `v0.2.0`. `NewNode` currently requires Etcd; this is not a fully standalone local cache library.

[![Go](https://img.shields.io/badge/Go-1.24.4+-00ADD8?style=flat-square&logo=go&logoColor=white)](https://go.dev/)
[![Etcd](https://img.shields.io/badge/Etcd-v3-419EDA?style=flat-square&logo=etcd&logoColor=white)](https://etcd.io/)
[![gRPC](https://img.shields.io/badge/gRPC-Protobuf-244c5a?style=flat-square)](https://grpc.io/)
[![License](https://img.shields.io/badge/license-MIT-blue?style=flat-square)](LICENSE)
[![Last Commit](https://img.shields.io/github/last-commit/Rson9/kamaCache?style=flat-square&logo=github)](https://github.com/Rson9/kamaCache/commits/main)
[![Stars](https://img.shields.io/github/stars/Rson9/kamaCache?style=flat-square&logo=github)](https://github.com/Rson9/kamaCache/stargazers)
[![Forks](https://img.shields.io/github/forks/Rson9/kamaCache?style=flat-square&logo=github)](https://github.com/Rson9/kamaCache/forks)

**English** | [简体中文](README.zh_CN.md)

## Overview

kamaCache builds a distributed cache cluster from peer nodes registered in Etcd. `Get` first checks the local cache of the responsible node, falls back to the caller-provided `Getter` on a miss, and never keeps inconsistent remote copies.

## Features

- **Local in-memory cache**: supports LRU; the internal implementation also includes LRU2 (2Q).
- **Distributed routing**: consistent hashing selects the responsible node and minimizes key migration when nodes change.
- **Service discovery**: nodes register and discover each other through Etcd; nodes sharing a `ServiceName` form one cache cluster.
- **gRPC communication**: cross-node `Get`, `Set` and `Delete`.
- **Loader fallback**: calls the application-provided `Getter` on a cache miss and writes the result into local cache.
- **Request coalescing**: concurrent loads of the same key on a node are merged with singleflight.
- **Multiple cache groups**: one node can host multiple isolated `Group`s.
- **Read-only value view**: `Get` returns a `ByteView` to prevent callers from mutating cached data.

## Tech Stack

- Go 1.24.4+
- Etcd v3 (service discovery and node registration)
- gRPC + Protobuf (inter-node communication)
- Consistent hashing, LRU / LRU2, singleflight
- Logrus

## How It Works

```mermaid
flowchart LR
    A[Application] --> B[Group.Get]
    B --> C{Local cache hit?}
    C -->|Yes| D[Return ByteView]
    C -->|No| E[Pick node via consistent hash]
    E -->|Local node| F[Call Getter]
    E -->|Remote node| G[gRPC request to remote node]
    G -->|Remote miss| H[Remote node calls Getter]
    F --> I[Write responsible node cache]
    H --> I
    I --> D
```

`Set` and `Delete` are routed to the node responsible for the key. When the call succeeds, the responsible node has completed the operation. Cache data only lives on the responsible node to avoid inconsistent remote copies; if remote synchronization fails, the method returns an error.

## Requirements

- Go `1.24.4` or later (see `go.mod`).
- An Etcd service, defaulting to `localhost:2379`.

One way to start local Etcd:

```bash
etcd \
  --listen-client-urls http://127.0.0.1:2379 \
  --advertise-client-urls http://127.0.0.1:2379
```

An existing Etcd instance can also be used. `WithEtcdEndpoints` is used for service discovery, node registration and the server-side Etcd client.

## Installation

```bash
go get github.com/rson9/kamaCache@v0.2.0
```

Import the public package:

```go
import "github.com/rson9/kamaCache/kamacache"
```

## Quick Start

The example below starts a node, creates a cache group named `users` and demonstrates a loader-backed read. Start Etcd first.

```go
package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"

	"github.com/rson9/kamaCache/kamacache"
)

func main() {
	node, err := kamacache.NewNode(
		// Must be an address this node listens on; reachable by peers in multi-host deployments.
		kamacache.WithSelfAddr("127.0.0.1:8000"),
		kamacache.WithEtcdEndpoints([]string{"http://127.0.0.1:2379"}),
		kamacache.WithServiceName("demo-cache"),
	)
	if err != nil {
		log.Fatal(err)
	}

	users, err := node.NewGroup(
		"users",
		kamacache.GetterFunc(func(ctx context.Context, key string) ([]byte, error) {
			// Query a database or other data source here.
			return []byte(fmt.Sprintf("value-for-%s", key)), nil
		}),
		kamacache.WithMaxBytes(64<<20), // 64 MiB
	)
	if err != nil {
		node.Shutdown()
		log.Fatal(err)
	}

	// Node.Run blocks; usually run it in a goroutine.
	runErr := make(chan error, 1)
	go func() { runErr <- node.Run() }()

	value, err := users.Get(context.Background(), "user:1")
	if err != nil {
		node.Shutdown()
		log.Fatal(err)
	}
	log.Printf("user:1 = %s", value.String())

	stop, stopCancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stopCancel()
	select {
	case <-stop.Done():
		node.Shutdown()
	case err := <-runErr:
		if err != nil {
			log.Fatal(err)
		}
	}
}
```

Save as `main.go` and run:

```bash
go run .
```

### Multi-node Deployment

Use the same `ServiceName` and Etcd cluster in multiple processes or instances, and give each node a distinct `SelfAddr`:

| Node | `SelfAddr` | `ServiceName` |
| --- | --- | --- |
| A | `10.0.0.11:8000` | `production-cache` |
| B | `10.0.0.12:8000` | `production-cache` |
| C | `10.0.0.13:8000` | `production-cache` |

Every node must register the same `Group` names. `SelfAddr` is used for both gRPC listening and service registration; do not use `localhost` or `127.0.0.1` in cross-host deployments.

## Usage

### Creating a Node

```go
node, err := kamacache.NewNode(
	kamacache.WithSelfAddr("10.0.0.11:8000"),
	kamacache.WithEtcdEndpoints([]string{"http://10.0.0.10:2379"}),
	kamacache.WithServiceName("production-cache"),
)
```

Common node options:

| Option | Description |
| --- | --- |
| `WithSelfAddr` | Listening and registration address of this node. Required. |
| `WithEtcdEndpoints` | Etcd endpoints for service discovery. Required. |
| `WithServiceName` | Cluster name; nodes with the same name discover each other. Defaults to `kamacache`. |
| `WithLogger` | Custom Logrus logger. |
| `WithEtcdLeaseTTL` | Public config entry for node lease TTL; the current registration implementation still uses a fixed 10-second lease. |

### Creating a Cache Group

```go
group, err := node.NewGroup(
	"users",
	getter,
	kamacache.WithMaxBytes(64<<20),
	kamacache.WithCacheType(kamacache.LRU),
)
```

`WithMaxBytes` is especially important for LRU and should be set to a positive value. Supported public group options:

- `WithMaxBytes(bytes)`: maximum LRU capacity in bytes.
- `WithCacheType(kamacache.LRU)`: use the LRU policy.
- `WithCacheType(kamacache.LRU2)`: use the internal LRU2 implementation; fine-grained bucket capacity is not exposed publicly.
- `WithOnEvicted(fn)`: eviction callback; its argument type currently references `internal/store`, which limits use from external modules.

### Get, Set and Delete

```go
ctx := context.Background()

value, err := group.Get(ctx, "user:1")
if err != nil {
	// Errors from Getter or remote nodes are returned here.
	return err
}

fmt.Println(value.String())       // string value
bytes := value.ByteSlice()        // returns a copy
_ = value.Len()                   // data length

if err := group.Set("user:1", []byte("updated")); err != nil {
	return err
}
if err := group.Delete("user:1"); err != nil {
	return err
}
```

Notes:

- `key` must not be empty; otherwise `Get`, `Set` and `Delete` return an error.
- `Get` returns a `ByteView`; use `ByteSlice` to get a mutable copy.
- The public `Group` API does not expose TTL/expiration settings yet.
- Call `Shutdown` when the node exits to close gRPC, the Etcd client and peer connections.

## Project Structure

```text
kamacache/                  Public API: Node, Group, Getter, options
internal/cache/             ByteView and cache wrappers
internal/store/             LRU, LRU2 and storage implementation
internal/group/             Cache groups, loader fallback and coordination
internal/peer/              Consistent hashing, peers and discovery
internal/server/            gRPC server
internal/proto/kama/v1/     Protobuf definitions
example/                    Multi-node integration test example
```

## Development

```bash
make build        # build all Go packages
make test-unit    # run internal unit tests
make test         # run all tests (including embedded-Etcd integration tests)
make race         # race detector
make vet          # go vet
make check        # format check + vet + all tests
```

## Limitations

- `NewNode` currently requires Etcd endpoints; there is no local-only `Node` mode yet.
- Cross-node `Set`/`Delete` are synchronous calls confirmed by the responsible node, but the cache provides no cross-node strong-consistency transaction semantics.
- The repository currently has no YAML/TOML configuration loading, Docker/Helm deployment, dashboard or authentication.
- Some advanced cache parameters are not fully exposed through the public API; production deployments still need additional configuration and observability validation.

## License

Licensed under the [MIT License](LICENSE).
