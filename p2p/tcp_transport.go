package p2p

import (
	"fmt"
	"net"
	"sync"
)

// TCPPeer represent the remote node over a TCP established connection
type TCPPeer struct {
	// conn is the underlying connection of the peer
	conn net.Conn
	// if we dial and retrieve a conn=> outbound =true
	// if we accept and retrieve a conn => outbound = false
	outbound bool
}

func NewTCPPeer(conn net.Conn, outbound bool) *TCPPeer {
	return &TCPPeer{
		conn:     conn,
		outbound: outbound,
	}
}

type TCPTransportOps struct {
	ListenAddr    string
	HandshakeFunc HandshakeFunc
	Decoder       Decoder
}

type TCPTransport struct {
	TCPTransportOps
	// listenAddress string
	listener net.Listener
	// shakehands    HandshakeFunc
	// decoder       Decoder
	// good practive to keep mutex above the thing we want to protect
	mu    sync.RWMutex
	peers map[net.Addr]Peer
}

func NewTCPTransport(opts TCPTransportOps) *TCPTransport {
	return &TCPTransport{
		TCPTransportOps: opts,
		// shakehands:    NOPHandshakeFunc,
		// listenAddress: listenAddr,
	}
}

func (t *TCPTransport) ListenAndAccept() error {
	//var err error

	ln, err := net.Listen("tcp", t.ListenAddr)
	if err != nil {
		return err
	}
	t.listener = ln
	go t.startAcceptLoop()
	return nil
}

func (t *TCPTransport) startAcceptLoop() {
	for {
		conn, err := t.listener.Accept()
		if err != nil {
			fmt.Printf("TCP accept error %s\n", err)
		}
		fmt.Printf("new incoming connection %v\n", conn)
		go t.handleConn(conn)
	}
}

type Temp struct{}

func (t *TCPTransport) handleConn(conn net.Conn) {
	peer := NewTCPPeer(conn, true)

	if err := t.HandshakeFunc(peer); err != nil {
		conn.Close()
		fmt.Printf("TCP handshake error %s\n", err)
		return
	}

	// lenDecodeError:=0
	//Read Loop
	msg := &Message{}
	//buf := make([]byte,2000)
	for {
		if err := t.Decoder.Decode(conn, msg); err != nil {
			// 	// lenDecodeError++
			// 	// if lenDecodeError>=5{
			// 	// 	// DROP CONNECTION SPAM PROTECTION
			// 	// }
			fmt.Printf("TCP error: %s\n", err)
			continue
		}

		// n,err:= conn.Read(buf)
		// if err!=nil{
		// 	fmt.Printf("TCP error: %s\n",err)
		// }

		msg.From = conn.RemoteAddr()

		fmt.Printf("message: %+v\n", msg)
	}

}
