package main

import (
	"bytes"
	"distributed-file-storage/p2p"
	"encoding/gob"
	"fmt"
	"io"
	"log"
	"sync"
)

type FileSeverOpts struct {
	ListenAddr        string
	StorageRoot       string
	PathTransformFunc PathTransformFunc
	Transport         p2p.Transport
	BootStrapNodes    []string
}

type FileServer struct {
	FileSeverOpts

	peerLock sync.Mutex
	peers    map[string]p2p.Peer

	store  *Store
	quitch chan struct{}
}

func NewFileServer(opts FileSeverOpts) *FileServer {
	storeOpts := StoreOpts{
		Root:              opts.StorageRoot,
		PathTransformFunc: opts.PathTransformFunc,
	}
	return &FileServer{
		FileSeverOpts: opts,
		store:         NewStore(storeOpts),
		peers:         make(map[string]p2p.Peer),
		quitch:        make(chan struct{}),
	}
}

func (s *FileServer) Stop() {
	close(s.quitch)
}

type Message struct {
	From    string
	Payload any
}

type DataMessage struct {
	Key  string
	Data []byte
}

func (s *FileServer) broadcast(msg *Message) error {
	peers := []io.Writer{}
	for _, peer := range s.peers {
		peers = append(peers, peer)
	}
	mw := io.MultiWriter(peers...)
	return gob.NewEncoder(mw).Encode(msg)
	// does the same task as the above code
	// for _, peer := range s.peers {
	// 	if err := gob.NewEncoder(peer).Encode(p); err != nil {
	// 		return err
	// 	}
	// }
	// return nil
}

func (s *FileServer) StoreData(key string, r io.Reader) error {
	// 1. store this file to disk
	// 2. broadcast this file to all the known peer in the network

	buf := new(bytes.Buffer)
	tee := io.TeeReader(r, buf)

	if err := s.store.Write(key, tee); err != nil {
		return err
	}

	// after we read the reader will be empty, but we need to
	//  also send it back to other peer on the network
	// for that we are using teeReader

	// _, err := io.Copy(buf, r)
	// if err != nil {
	// 	return err
	// } old version bug solved using teeReader

	p := &DataMessage{
		Key:  key,
		Data: buf.Bytes(),
	}
	fmt.Println(buf.Bytes())
	return s.broadcast(&Message{
		From:    "todo",
		Payload: p,
	})
}

func (s *FileServer) OnPeer(p p2p.Peer) error {
	s.peerLock.Lock()
	defer s.peerLock.Unlock()
	s.peers[p.RemoteAddr().String()] = p

	log.Printf("connected with remote peer %s", p.RemoteAddr())
	return nil
}

func (s *FileServer) loop() {
	defer func() {
		log.Println("file server stopped due to user quit down")
		s.Transport.Close()
	}()

	for {
		select {
		case msg := <-s.Transport.Consume():
			var m Message
			if err := gob.NewDecoder(bytes.NewReader(msg.Payload)).Decode(&m); err != nil {
				log.Println(err)
			}

			if err := s.handleMessage(&m); err != nil {
				log.Println(err)
			}
		case <-s.quitch:
			return
		}
	}
}

func (s *FileServer) handleMessage(msg *Message) error {
	switch v := msg.Payload.(type) {
	case *DataMessage:
		fmt.Printf("received data: %+v\n", v)

	}
	return nil
}

func (s *FileServer) bootStrapNetworks() error {
	for _, addr := range s.BootStrapNodes {
		if len(addr) == 0 {
			continue
		}
		go func(addr string) {
			if err := s.Transport.Dial(addr); err != nil {
				log.Println("dial error:", err)
			}
		}(addr)
	}

	return nil
}

func (s *FileServer) Start() error {
	if err := s.Transport.ListenAndAccept(); err != nil {
		return err
	}

	s.bootStrapNetworks()

	s.loop()

	return nil
}

func (s *FileServer) Store(key string, r io.Reader) error {
	return s.store.Write(key, r)
}
