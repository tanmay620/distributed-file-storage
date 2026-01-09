package main

import (
	"distributed-file-storage/p2p"
	"fmt"
	"log"
)

func OnPeer(p p2p.Peer) error {
	fmt.Printf("doing some login with peer outside of the tcp_transport")
	return nil
}

func main() {
	tcpOpts := p2p.TCPTransportOps{
		ListenAddr:    ":3000",
		HandshakeFunc: p2p.NOPHandshakeFunc,
		Decoder:       p2p.DefaultDecoder{},
		OnPeer:        OnPeer,
	}
	tr := p2p.NewTCPTransport(tcpOpts)

	go func() {
		for {
			msg := <-tr.Consume()
			fmt.Printf("%+v\n", msg)
		}
	}()

	if err := tr.ListenAndAccept(); err != nil {
		log.Fatal(err)
	}

	fmt.Printf("process started\n")

	select {}

}
