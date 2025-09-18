package main

import (
	"encoding/json"
	"fmt"
	"log"
	"sync"
	"time"
)

type ServerOpts struct {
	Transport      Transport
	BootstrapNodes []string
}

type Server struct {
	ServerOpts

	peerLock sync.Mutex
	peers    map[PeerId]Peer

	quitch chan struct{}
}

func NewServer(opts ServerOpts) *Server {
	return &Server{
		ServerOpts: opts,
		peerLock:   sync.Mutex{},
		peers:      make(map[PeerId]Peer),
		quitch:     make(chan struct{}),
	}
}

type MessageType uint8

const (
	PEER_LIST_REQUEST MessageType = iota
	PEER_LIST_RESPONSE
	HEARTBEAT
	DATA_GOSSIP
)

type GossipMessage struct {
	Type      MessageType
	TTL       int
	Timestamp int64
	Data      []byte
}

func (s *Server) Start() error {
	peerCh, err := s.Transport.ListenAndAccept()
	if err != nil {
		return fmt.Errorf("failed to start listening: %w", err)
	}

	go s.handleIncomingPeers(peerCh)
	go s.messageLoop()

	if err := s.bootstrapNetwork(); err != nil {
		return fmt.Errorf("bootstrap failed: %w", err)
	}

	fmt.Printf("[%s] Server started successfully\n", s.Transport.Addr())
	return nil
}

func (s *Server) sendPeerListRequest(peer Peer) {
	msg := &GossipMessage{
		Type:      PEER_LIST_REQUEST,
		TTL:       3,
		Timestamp: time.Now().Unix(),
		Data:      []byte{},
	}

	data, err := json.Marshal(msg)
	if err != nil {
		log.Println("failed to marshal peer list request:", err)
		return
	}
	if _, err := peer.Send(data); err != nil {
		log.Println("failed to send peer list request:", err)
	}
}

func (s *Server) addPeer(peer Peer) {
	s.peerLock.Lock()
	defer s.peerLock.Unlock()

	s.peers[peer.Id()] = peer
	fmt.Printf("[%s] Added peer: %s (total: %d)\n",
		s.Transport.Addr(), peer.Id(), len(s.peers))
}

func (s *Server) removePeer(id PeerId) {
	s.peerLock.Lock()
	defer s.peerLock.Unlock()
	if _, exists := s.peers[id]; exists {
		delete(s.peers, id)
		fmt.Printf("[%s] Removed peer: %s (total: %d)\n",
			s.Transport.Addr(), id, len(s.peers))
	}
}

func (s *Server) sendHeartbeat(peer Peer) error {
	msg := &GossipMessage{
		Type:      HEARTBEAT,
		TTL:       1,
		Timestamp: time.Now().Unix(),
		Data:      []byte("ping"),
	}
	data, err := json.Marshal(msg)
	if err != nil {
		return fmt.Errorf("failed to marshal heartbeat message: %w", err)
	}
	_, err = peer.Send(data)
	return err
}

func (s *Server) startHeartbeat(peer Peer) {
	go func() {
		ticker := time.NewTicker(30 * time.Second)
		defer ticker.Stop()

		for {
			select {
			case <-ticker.C:
				if err := s.sendHeartbeat(peer); err != nil {
					log.Printf("Heartbeat failed for %s: %v", peer.Id(), err)
					s.removePeer(peer.Id())
					return
				}
			case <-s.quitch:
				return
			}
		}
	}()
}

func (s *Server) bootstrapNetwork() error {
	var wg sync.WaitGroup

	for _, addr := range s.BootstrapNodes {
		if len(addr) == 0 {
			continue
		}

		wg.Add(1)
		go func(addr string) {
			defer wg.Done()

			fmt.Printf("[%s] bootstrapping to %s\n", s.Transport.Addr(), addr)

			peer, err := s.Transport.Dial(addr)
			if err != nil {
				log.Printf("Failed to connect to %s: %v", addr, err)
				return
			}

			s.addPeer(peer)
			s.sendPeerListRequest(peer)
			s.startHeartbeat(peer)

			fmt.Printf("[%s] Successfully connected to %s\n",
				s.Transport.Addr(), peer.Id())

		}(addr)
	}

	go func() {
		wg.Wait()
		fmt.Printf("[%s] Bootstrap complete. Connected to %d peers\n",
			s.Transport.Addr(), len(s.peers))
	}()

	return nil
}

func (s *Server) handleIncomingPeers(peerCh <-chan Peer) {
	for {
		select {
		case peer := <-peerCh:
			fmt.Printf("[%s] New incoming peer: %s\n", s.Transport.Addr(), peer.Id())
			s.addPeer(peer)
			s.startHeartbeat(peer)
			s.sendPeerListResponse(peer)
		case <-s.quitch:
			return
		}
	}
}
func (s *Server) messageLoop() {
	msgCh := s.Transport.Consume()

	for {
		select {
		case msg := <-msgCh:
			s.handleMessage(msg)
		case <-s.quitch:
			return
		}
	}
}

func (s *Server) handleMessage(msg Message) {
	var gossipMsg GossipMessage
	if err := json.Unmarshal(msg.Payload, &gossipMsg); err != nil {
		log.Printf("[%s] Failed to unmarshal message from %s: %v",
			s.Transport.Addr(), msg.From.Id(), err)
		return
	}

	if gossipMsg.TTL <= 0 {
		return
	}

	fmt.Printf("[%s] Received %s from %s (TTL: %d)\n",
		s.Transport.Addr(), s.messageTypeString(gossipMsg.Type), msg.From.Id(), gossipMsg.TTL)

	switch gossipMsg.Type {
	case PEER_LIST_REQUEST:
		s.handlePeerListRequest(msg.From)
	case PEER_LIST_RESPONSE:
		s.handlePeerListResponse(msg.From, gossipMsg.Data)
	case HEARTBEAT:
		s.handleHeartbeat(msg.From)
	case DATA_GOSSIP:
		s.handleDataGossip(msg.From, gossipMsg)
	default:
		log.Printf("[%s] Unknown message type: %d", s.Transport.Addr(), gossipMsg.Type)
	}
}

func (s *Server) handlePeerListRequest(from Peer) {
	s.sendPeerListResponse(from)
}

func (s *Server) handlePeerListResponse(from Peer, data []byte) {
	var peerList []string
	if err := json.Unmarshal(data, &peerList); err != nil {
		log.Printf("[%s] Failed to unmarshal peer list: %v", s.Transport.Addr(), err)
		return
	}

	fmt.Printf("[%s] Received peer list from %s: %v\n",
		s.Transport.Addr(), from.Id(), peerList)

	for _, addr := range peerList {
		if addr == s.Transport.Addr() {
			continue
		}

		if s.isPeerKnown(addr) {
			continue
		}

		go func(addr string) {
			peer, err := s.Transport.Dial(addr)
			if err != nil {
				log.Printf("[%s] Failed to connect to discovered peer %s: %v",
					s.Transport.Addr(), addr, err)
				return
			}

			s.addPeer(peer)
			s.startHeartbeat(peer)
			fmt.Printf("[%s] Connected to discovered peer: %s\n",
				s.Transport.Addr(), peer.Id())
		}(addr)
	}
}

func (s *Server) handleHeartbeat(from Peer) {

	msg := &GossipMessage{
		Type:      HEARTBEAT,
		TTL:       1,
		Timestamp: time.Now().Unix(),
		Data:      []byte("pong"),
	}

	response, err := json.Marshal(msg)
	if err != nil {
		log.Printf("[%s] Failed to marshal heartbeat response: %v", s.Transport.Addr(), err)
		return
	}

	if _, err := from.Send(response); err != nil {
		log.Printf("[%s] Failed to send heartbeat response to %s: %v",
			s.Transport.Addr(), from.Id(), err)
	}
}

func (s *Server) handleDataGossip(from Peer, gossipMsg GossipMessage) {
	fmt.Printf("[%s] Received gossip data from %s: %s\n",
		s.Transport.Addr(), from.Id(), string(gossipMsg.Data))

	if gossipMsg.TTL > 1 {
		s.forwardGossipMessage(from.Id(), gossipMsg)
	}
}

func (s *Server) sendPeerListResponse(to Peer) {
	s.peerLock.Lock()
	peerAddrs := make([]string, 0, len(s.peers))
	for _, peer := range s.peers {
		peerAddrs = append(peerAddrs, string(peer.Id()))
	}
	s.peerLock.Unlock()

	data, err := json.Marshal(peerAddrs)
	if err != nil {
		log.Printf("[%s] Failed to marshal peer list: %v", s.Transport.Addr(), err)
		return
	}

	msg := &GossipMessage{
		Type:      PEER_LIST_RESPONSE,
		TTL:       3,
		Timestamp: time.Now().Unix(),
		Data:      data,
	}

	response, err := json.Marshal(msg)
	if err != nil {
		log.Printf("[%s] Failed to marshal peer list response: %v", s.Transport.Addr(), err)
		return
	}

	if _, err := to.Send(response); err != nil {
		log.Printf("[%s] Failed to send peer list to %s: %v", s.Transport.Addr(), to.Id(), err)
	}
}

func (s *Server) forwardGossipMessage(fromId PeerId, gossipMsg GossipMessage) {
	gossipMsg.TTL-- // Decrement TTL

	data, err := json.Marshal(gossipMsg)
	if err != nil {
		log.Printf("[%s] Failed to marshal gossip message: %v", s.Transport.Addr(), err)
		return
	}

	s.peerLock.Lock()
	defer s.peerLock.Unlock()

	for _, peer := range s.peers {
		if peer.Id() == fromId {
			continue
		}

		go func(p Peer) {
			if _, err := p.Send(data); err != nil {
				log.Printf("[%s] Failed to forward gossip to %s: %v",
					s.Transport.Addr(), p.Id(), err)
			}
		}(peer)
	}
}

func (s *Server) isPeerKnown(addr string) bool {
	s.peerLock.Lock()
	defer s.peerLock.Unlock()

	for _, peer := range s.peers {
		if string(peer.Id()) == addr {
			return true
		}
	}
	return false
}

func (s *Server) messageTypeString(msgType MessageType) string {
	switch msgType {
	case PEER_LIST_REQUEST:
		return "PEER_LIST_REQUEST"
	case PEER_LIST_RESPONSE:
		return "PEER_LIST_RESPONSE"
	case HEARTBEAT:
		return "HEARTBEAT"
	case DATA_GOSSIP:
		return "DATA_GOSSIP"
	default:
		return "UNKNOWN"
	}
}

func (s *Server) Stop() {
	close(s.quitch)
	s.Transport.Close()
	fmt.Printf("[%s] Server stopped\n", s.Transport.Addr())
}
