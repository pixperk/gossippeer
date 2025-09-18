package main

import (
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"strings"
	"syscall"
)

func main() {
	var (
		listenAddr = flag.String("addr", ":3000", "Listen address for the server")
		seedPeers  = flag.String("seeds", "", "Comma-separated list of seed peer addresses")
		nodeID     = flag.String("id", "", "Node identifier (optional)")
	)
	flag.Parse()

	if *nodeID == "" {
		*nodeID = fmt.Sprintf("node-%s", strings.ReplaceAll(*listenAddr, ":", ""))
	}

	var bootstrapNodes []string
	if *seedPeers != "" {
		bootstrapNodes = strings.Split(*seedPeers, ",")
		for i, addr := range bootstrapNodes {
			bootstrapNodes[i] = strings.TrimSpace(addr)
		}
	}

	tcpOpts := TCPTransportOpts{
		ListenAddr:    *listenAddr,
		HandshakeFunc: NOPHandshakeFunc,
	}

	transport := NewTCPTransport(tcpOpts)

	serverOpts := ServerOpts{
		Transport:      transport,
		BootstrapNodes: bootstrapNodes,
	}

	server := NewServer(serverOpts)

	fmt.Printf("Starting gossip node [%s] on %s\n", *nodeID, *listenAddr)
	if len(bootstrapNodes) > 0 {
		fmt.Printf("Bootstrap peers: %v\n", bootstrapNodes)
	} else {
		fmt.Println("Starting as seed node")
	}

	if err := server.Start(); err != nil {
		log.Fatalf("Failed to start server: %v", err)
	}

	c := make(chan os.Signal, 1)
	signal.Notify(c, os.Interrupt, syscall.SIGTERM)

	fmt.Println("Server is running. Press Ctrl+C to stop...")
	<-c

	fmt.Println("\nShutting down...")
	server.Stop()
}
