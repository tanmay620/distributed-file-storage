package p2p

import "net"

// interface that represent remote node
type Peer interface {
	// interface embedding
	net.Conn
	Send([]byte) error
	ClosedStream()
}

// Transport handles communication betwen nodes in handler
type Transport interface {
	Addr() string
	Dial(string) error
	ListenAndAccept() error
	Consume() <-chan RPC
	Close() error
}
