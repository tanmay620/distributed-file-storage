package p2p

// interface that represent remote node
type Peer interface {
}

// Transport handles communication betwen nodes in handler
type Transport interface {
	ListenAndAccept() error
}
