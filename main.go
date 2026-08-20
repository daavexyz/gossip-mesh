package main

import (
	"bufio"
	"flag"
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/daavexyz/gossip-mesh/pkg/mesh"
	"github.com/daavexyz/gossip-mesh/pkg/protocol"
)

func main() {
	nodeID := flag.String("id", "", "unique node identifier (default: hostname-pid)")
	bindAddr := flag.String("addr", "127.0.0.1", "bind IP address")
	bindPort := flag.Int("port", 7946, "bind UDP port")
	joinAddr := flag.String("join", "", "peer to join on start (e.g. 127.0.0.1:7946)")
	flag.Parse()

	if *nodeID == "" {
		host, _ := os.Hostname()
		*nodeID = fmt.Sprintf("%s-%d", host, os.Getpid())
	}

	fmt.Printf("\033[1;36m" + `
  ___  ___  ___ ___ _ _ __  __ _ ___ ___
 / _ \/ _ \(_-</ -_) '_/ _\/ _' (_-</ -_)
 \___/\___/___/\__/_|  \__/\__,_/___/\__/
  P2P Cluster Gossip & Membership Engine
` + "\033[0m\n")

	cfg := mesh.Config{
		NodeID:         *nodeID,
		BindAddr:       *bindAddr,
		BindPort:       *bindPort,
		GossipInterval: 1 * time.Second,
		ProbeTimeout:   400 * time.Millisecond,
		GossipFanout:   3,
	}

	node := mesh.NewNode(cfg)
	if err := node.Start(); err != nil {
		fmt.Fprintf(os.Stderr, "[\033[31mERROR\033[0m] %v\n", err)
		os.Exit(1)
	}
	defer node.Stop()

	fmt.Printf("● Node '\033[1;32m%s\033[0m' listening on %s:%d\n", *nodeID, *bindAddr, *bindPort)

	if *joinAddr != "" {
		parts := strings.Split(*joinAddr, ":")
		if len(parts) == 2 {
			p, _ := strconv.Atoi(parts[1])
			fmt.Printf("Joining mesh cluster via %s:%d...\n", parts[0], p)
			if err := node.Join(parts[0], p); err != nil {
				fmt.Printf("[\033[31mFAIL\033[0m] Join failed: %v\n", err)
			} else {
				fmt.Println("[\033[32mOK\033[0m] Join packet transmitted.")
			}
		}
	}

	fmt.Println("\nInteractive commands:")
	fmt.Println("  members                List known cluster nodes and states")
	fmt.Println("  set <key> <val>        Replicate state update to mesh")
	fmt.Println("  get                    Print local key-value state")
	fmt.Println("  join <ip:port>         Join an existing node")
	fmt.Println("  exit                   Graceful shutdown\n")

	scanner := bufio.NewScanner(os.Stdin)
	for {
		fmt.Print("\033[1;34mgossip>\033[0m ")
		if !scanner.Scan() {
			break
		}
		line := strings.TrimSpace(scanner.Text())
		if line == "" {
			continue
		}

		parts := strings.Fields(line)
		cmd := strings.ToLower(parts[0])

		switch cmd {
		case "members", "peers", "nodes":
			peers := node.GetPeers()
			fmt.Println("\n--- Cluster Membership Table ---")
			for _, p := range peers {
				statusColor := "\033[32m"
				if p.State == protocol.StateDead {
					statusColor = "\033[31m"
				}
				fmt.Printf("  • %-20s %-16s %s%-8s\033[0m (last seen: %s ago)\n",
					p.ID, fmt.Sprintf("%s:%d", p.Address, p.Port), statusColor, p.State,
					time.Since(p.LastSeen).Round(time.Millisecond))
			}
			fmt.Println()

		case "set":
			if len(parts) < 3 {
				fmt.Println("Usage: set <key> <value>")
				continue
			}
			k := parts[1]
			v := strings.Join(parts[2:], " ")
			node.SetState(k, v)
			fmt.Printf("[\033[32mOK\033[0m] Replicated '%s' = '%s' to cluster\n", k, v)

		case "get", "state":
			st := node.GetState()
			fmt.Println("\n--- Replicated Mesh State ---")
			if len(st) == 0 {
				fmt.Println("  (empty state)")
			} else {
				for k, v := range st {
					fmt.Printf("  %s = %s\n", k, v)
				}
			}
			fmt.Println()

		case "join":
			if len(parts) < 2 {
				fmt.Println("Usage: join <ip:port>")
				continue
			}
			pair := strings.Split(parts[1], ":")
			if len(pair) == 2 {
				p, _ := strconv.Atoi(pair[1])
				_ = node.Join(pair[0], p)
				fmt.Printf("Join packet sent to %s:%d\n", pair[0], p)
			}

		case "exit", "quit":
			fmt.Println("Shutting down node...")
			return

		default:
			fmt.Println("Unknown command. Available: members, set, get, join, exit")
		}
	}
}
