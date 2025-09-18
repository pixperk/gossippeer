package main

import "net"

type PeerId string

type Peer interface {
	net.Conn
	Send([]byte) (int, error)
	Id() PeerId
}

type Message struct {
	From    Peer
	Payload []byte
}

type Transport interface {
	Addr() string
	ListenAndAccept() (<-chan Peer, error)
	Close() error
	Consume() <-chan Message
	Dial(addr string) (Peer, error)
}
