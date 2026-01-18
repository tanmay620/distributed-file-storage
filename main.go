package main

import (
	"bytes"
	"distributed-file-storage/p2p"
	"fmt"
	"io"
	"log"
	"time"
)

func makeServer(listenAddr string, nodes ...string) *FileServer {
	tcpTransportOps := p2p.TCPTransportOps{
		ListenAddr:    listenAddr,
		HandshakeFunc: p2p.NOPHandshakeFunc,
		Decoder:       p2p.DefaultDecoder{},
		// TODO: OnPeer function
	}
	tcpTransport := p2p.NewTCPTransport(tcpTransportOps)

	fileServerOpts := FileSeverOpts{
		EncKey:            newEncryptionKey(),
		StorageRoot:       listenAddr + "_network",
		PathTransformFunc: CASPathTransformFunc,
		Transport:         tcpTransport,
		BootStrapNodes:    nodes,
	}
	s := NewFileServer(fileServerOpts)
	tcpTransport.OnPeer = s.OnPeer
	return s
}

func main() {
	s1 := makeServer(":3000", "")
	s2 := makeServer(":4000", ":3000")

	go func() {
		log.Fatal(s1.Start())
	}()

	time.Sleep(time.Second * 2)

	go s2.Start()
	time.Sleep(time.Second * 2)

	key := "coolpicture.jpg"
	data := bytes.NewReader([]byte("my big data file here"))
	s2.StoreData(key, data)
	time.Sleep(time.Millisecond * 50)
	if err := s2.store.Delete(key); err != nil {
		log.Fatal(err)
	}
	r, err := s2.Get(key)
	if err != nil {
		log.Fatal(err)
	}
	b, err := io.ReadAll(r)
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println(string(b))
	select {}
}
