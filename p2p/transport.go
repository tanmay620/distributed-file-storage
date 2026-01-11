package p2p

import "net"

// interface that represent remote node
type Peer interface {
	// interface embedding
	net.Conn
	Send([]byte) error
}

// Transport handles communication betwen nodes in handler
type Transport interface {
	Dial(string) error
	ListenAndAccept() error
	Consume() <-chan RPC
	Close() error
}
