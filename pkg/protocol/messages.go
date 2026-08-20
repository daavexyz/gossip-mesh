package protocol

import "time"

type MessageType string

const (
	MsgPing   MessageType = "PING"
	MsgAck    MessageType = "ACK"
	MsgJoin   MessageType = "JOIN"
	MsgSync   MessageType = "SYNC"
	MsgUpdate MessageType = "UPDATE"
	MsgLeave  MessageType = "LEAVE"
)

type NodeState string

const (
	StateAlive   NodeState = "ALIVE"
	StateSuspect NodeState = "SUSPECT"
	StateDead    NodeState = "DEAD"
)

type NodeInfo struct {
	ID       string    `json:"id"`
	Address  string    `json:"address"`
	Port     int       `json:"port"`
	State    NodeState `json:"state"`
	Incarn   uint64    `json:"incarnation"`
	LastSeen time.Time `json:"last_seen"`
}

type Packet struct {
	Type      MessageType       `json:"type"`
	SenderID  string            `json:"sender_id"`
	SenderAddr string           `json:"sender_addr"`
	SenderPort int              `json:"sender_port"`
	Incarn    uint64            `json:"incarnation"`
	Nodes     []NodeInfo        `json:"nodes,omitempty"`
	Payload   map[string]string `json:"payload,omitempty"`
	Timestamp int64             `json:"timestamp"`
}
