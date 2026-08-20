package mesh

import (
	"context"
	"encoding/json"
	"fmt"
	"math/rand"
	"net"
	"sync"
	"time"

	"github.com/daavexyz/gossip-mesh/pkg/protocol"
)

type Config struct {
	NodeID        string
	BindAddr      string
	BindPort      int
	GossipInterval time.Duration
	ProbeTimeout  time.Duration
	GossipFanout  int
}

type Node struct {
	cfg     Config
	conn    *net.UDPConn
	peers   map[string]*protocol.NodeInfo
	state   map[string]string
	mu      sync.RWMutex
	ctx     context.Context
	cancel  context.CancelFunc
	running bool
}

func NewNode(cfg Config) *Node {
	if cfg.GossipInterval <= 0 {
		cfg.GossipInterval = 1 * time.Second
	}
	if cfg.ProbeTimeout <= 0 {
		cfg.ProbeTimeout = 500 * time.Millisecond
	}
	if cfg.GossipFanout <= 0 {
		cfg.GossipFanout = 3
	}

	ctx, cancel := context.WithCancel(context.Background())

	return &Node{
		cfg:    cfg,
		peers:  make(map[string]*protocol.NodeInfo),
		state:  make(map[string]string),
		ctx:    ctx,
		cancel: cancel,
	}
}

func (n *Node) Start() error {
	addr := net.UDPAddr{
		IP:   net.ParseIP(n.cfg.BindAddr),
		Port: n.cfg.BindPort,
	}

	conn, err := net.ListenUDP("udp", &addr)
	if err != nil {
		return fmt.Errorf("failed to bind UDP on %s:%d: %w", n.cfg.BindAddr, n.cfg.BindPort, err)
	}
	n.conn = conn
	n.running = true

	// Self registration in peers
	n.mu.Lock()
	n.peers[n.cfg.NodeID] = &protocol.NodeInfo{
		ID:       n.cfg.NodeID,
		Address:  n.cfg.BindAddr,
		Port:     n.cfg.BindPort,
		State:    protocol.StateAlive,
		Incarn:   1,
		LastSeen: time.Now(),
	}
	n.mu.Unlock()

	go n.listenLoop()
	go n.gossipLoop()

	return nil
}

func (n *Node) Join(peerAddr string, peerPort int) error {
	packet := protocol.Packet{
		Type:       protocol.MsgJoin,
		SenderID:   n.cfg.NodeID,
		SenderAddr: n.cfg.BindAddr,
		SenderPort: n.cfg.BindPort,
		Incarn:     1,
		Timestamp:  time.Now().UnixMilli(),
	}
	return n.sendPacket(peerAddr, peerPort, packet)
}

func (n *Node) SetState(key, val string) {
	n.mu.Lock()
	n.state[key] = val
	n.mu.Unlock()

	// Broadcast update
	n.broadcast(protocol.Packet{
		Type:       protocol.MsgUpdate,
		SenderID:   n.cfg.NodeID,
		SenderAddr: n.cfg.BindAddr,
		SenderPort: n.cfg.BindPort,
		Payload:    map[string]string{key: val},
		Timestamp:  time.Now().UnixMilli(),
	})
}

func (n *Node) GetState() map[string]string {
	n.mu.RLock()
	defer n.mu.RUnlock()
	copy := make(map[string]string)
	for k, v := range n.state {
		copy[k] = v
	}
	return copy
}

func (n *Node) GetPeers() []protocol.NodeInfo {
	n.mu.RLock()
	defer n.mu.RUnlock()
	var list []protocol.NodeInfo
	for _, p := range n.peers {
		list = append(list, *p)
	}
	return list
}

func (n *Node) listenLoop() {
	buf := make([]byte, 65535)
	for {
		select {
		case <-n.ctx.Done():
			return
		default:
			_ = n.conn.SetReadDeadline(time.Now().Add(1 * time.Second))
			nBytes, src, err := n.conn.ReadFromUDP(buf)
			if err != nil {
				continue
			}

			var pkt protocol.Packet
			if err := json.Unmarshal(buf[:nBytes], &pkt); err != nil {
				continue
			}

			n.handlePacket(pkt, src)
		}
	}
}

func (n *Node) handlePacket(pkt protocol.Packet, src *net.UDPAddr) {
	n.mu.Lock()
	defer n.mu.Unlock()

	// Update sender in peer list
	if pkt.SenderID != n.cfg.NodeID && pkt.SenderID != "" {
		if existing, ok := n.peers[pkt.SenderID]; ok {
			existing.LastSeen = time.Now()
			existing.State = protocol.StateAlive
		} else {
			n.peers[pkt.SenderID] = &protocol.NodeInfo{
				ID:       pkt.SenderID,
				Address:  pkt.SenderAddr,
				Port:     pkt.SenderPort,
				State:    protocol.StateAlive,
				Incarn:   pkt.Incarn,
				LastSeen: time.Now(),
			}
		}
	}

	switch pkt.Type {
	case protocol.MsgPing:
		ack := protocol.Packet{
			Type:       protocol.MsgAck,
			SenderID:   n.cfg.NodeID,
			SenderAddr: n.cfg.BindAddr,
			SenderPort: n.cfg.BindPort,
			Timestamp:  time.Now().UnixMilli(),
		}
		_ = n.sendPacketDirect(src, ack)

	case protocol.MsgJoin:
		// Send full peer table & state sync to new member
		var nodes []protocol.NodeInfo
		for _, p := range n.peers {
			nodes = append(nodes, *p)
		}

		syncPkt := protocol.Packet{
			Type:       protocol.MsgSync,
			SenderID:   n.cfg.NodeID,
			SenderAddr: n.cfg.BindAddr,
			SenderPort: n.cfg.BindPort,
			Nodes:      nodes,
			Payload:    n.state,
			Timestamp:  time.Now().UnixMilli(),
		}
		_ = n.sendPacketDirect(src, syncPkt)

	case protocol.MsgSync:
		for _, peer := range pkt.Nodes {
			if peer.ID != n.cfg.NodeID {
				if _, ok := n.peers[peer.ID]; !ok {
					n.peers[peer.ID] = &protocol.NodeInfo{
						ID:       peer.ID,
						Address:  peer.Address,
						Port:     peer.Port,
						State:    protocol.StateAlive,
						Incarn:   peer.Incarn,
						LastSeen: time.Now(),
					}
				}
			}
		}
		for k, v := range pkt.Payload {
			n.state[k] = v
		}

	case protocol.MsgUpdate:
		for k, v := range pkt.Payload {
			n.state[k] = v
		}
	}
}

func (n *Node) gossipLoop() {
	ticker := time.NewTicker(n.cfg.GossipInterval)
	defer ticker.Stop()

	for {
		select {
		case <-n.ctx.Done():
			return
		case <-ticker.C:
			n.mu.RLock()
			var candidates []*protocol.NodeInfo
			now := time.Now()
			for id, p := range n.peers {
				if id == n.cfg.NodeID {
					continue
				}
				// Mark dead if not seen in 5x interval
				if now.Sub(p.LastSeen) > 5*n.cfg.GossipInterval {
					p.State = protocol.StateDead
				}
				if p.State == protocol.StateAlive {
					candidates = append(candidates, p)
				}
			}
			n.mu.RUnlock()

			if len(candidates) == 0 {
				continue
			}

			// Randomly select k peers
			rand.Shuffle(len(candidates), func(i, j int) {
				candidates[i], candidates[j] = candidates[j], candidates[i]
			})

			fanout := n.cfg.GossipFanout
			if fanout > len(candidates) {
				fanout = len(candidates)
			}

			for i := 0; i < fanout; i++ {
				peer := candidates[i]
				ping := protocol.Packet{
					Type:       protocol.MsgPing,
					SenderID:   n.cfg.NodeID,
					SenderAddr: n.cfg.BindAddr,
					SenderPort: n.cfg.BindPort,
					Timestamp:  time.Now().UnixMilli(),
				}
				_ = n.sendPacket(peer.Address, peer.Port, ping)
			}
		}
	}
}

func (n *Node) broadcast(pkt protocol.Packet) {
	n.mu.RLock()
	peers := make([]*protocol.NodeInfo, 0, len(n.peers))
	for _, p := range n.peers {
		if p.ID != n.cfg.NodeID && p.State == protocol.StateAlive {
			peers = append(peers, p)
		}
	}
	n.mu.RUnlock()

	for _, p := range peers {
		_ = n.sendPacket(p.Address, p.Port, pkt)
	}
}

func (n *Node) sendPacket(addr string, port int, pkt protocol.Packet) error {
	dst, err := net.ResolveUDPAddr("udp", fmt.Sprintf("%s:%d", addr, port))
	if err != nil {
		return err
	}
	return n.sendPacketDirect(dst, pkt)
}

func (n *Node) sendPacketDirect(dst *net.UDPAddr, pkt protocol.Packet) error {
	data, err := json.Marshal(pkt)
	if err != nil {
		return err
	}
	_, err = n.conn.WriteToUDP(data, dst)
	return err
}

func (n *Node) Stop() {
	n.cancel()
	if n.conn != nil {
		_ = n.conn.Close()
	}
}
