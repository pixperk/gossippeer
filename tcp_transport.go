package main

import (
	"errors"
	"fmt"
	"net"
)

type TCPPeer struct {
	net.Conn
	id       PeerId
	outbound bool
}

func NewTCPPeer(conn net.Conn, outbound bool) *TCPPeer {
	return &TCPPeer{
		Conn:     conn,
		id:       generatePeerId(conn),
		outbound: outbound,
	}
}

func (p *TCPPeer) Send(data []byte) (int, error) {
	return p.Conn.Write(data)
}

func (p *TCPPeer) Id() PeerId {
	return p.id
}

type TCPTransportOpts struct {
	ListenAddr    string
	HandshakeFunc HandShakeFunc
	OnPeer        func(Peer) error
}

type TCPTransport struct {
	TCPTransportOpts
	listener net.Listener
	msgCh    chan Message
	peerCh   chan Peer
}

func NewTCPTransport(opts TCPTransportOpts) *TCPTransport {
	return &TCPTransport{
		TCPTransportOpts: opts,
		msgCh:            make(chan Message, 100),
		peerCh:           make(chan Peer, 100),
	}
}

func (t *TCPTransport) Addr() string {
	return t.ListenAddr
}

func (t *TCPTransport) Consume() <-chan Message {
	return t.msgCh
}

func (t *TCPTransport) ListenAndAccept() (<-chan Peer, error) {
	ln, err := net.Listen("tcp", t.ListenAddr)
	if err != nil {
		return nil, err
	}
	t.listener = ln

	go t.acceptLoop()
	return t.peerCh, nil
}

func (t *TCPTransport) Dial(addr string) (Peer, error) {
	conn, err := net.Dial("tcp", addr)
	if err != nil {
		return nil, err
	}

	peer := NewTCPPeer(conn, true)
	go t.handleConn(conn, true)

	return peer, nil
}

func (t *TCPTransport) acceptLoop() {
	for {
		conn, err := t.listener.Accept()
		if errors.Is(err, net.ErrClosed) {
			return
		}
		if err != nil {
			fmt.Printf("TCP accept error : %s\n", err)
		}
		fmt.Printf("new incoming connection %v\n", conn)
		go t.handleConn(conn, false)
	}
}

func (t *TCPTransport) handleConn(conn net.Conn, outbound bool) {
	var err error
	defer func() {
		fmt.Printf("dropping peer connection : %s", err)
		conn.Close()
	}()
	peer := NewTCPPeer(conn, outbound)

	if err := t.HandshakeFunc(peer); err != nil {
		return
	}

	if t.OnPeer != nil {
		if err := t.OnPeer(peer); err != nil {
			return
		}
	}

	//read
	for {
		buf := make([]byte, 1024)
		n, err := conn.Read(buf)
		if err != nil {
			fmt.Printf("error reading message : %s\n", err)
			return
		}

		msg := Message{
			From:    peer,
			Payload: buf[:n],
		}
		t.msgCh <- msg
	}
}

func (t *TCPTransport) Close() error {
	if t.listener != nil {
		return t.listener.Close()
	}
	return nil
}

func generatePeerId(conn net.Conn) PeerId {
	return PeerId(conn.RemoteAddr().String())
}
