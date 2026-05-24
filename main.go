package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"net"
	"os"
)

var options struct {
	listenAddress string
	remoteAddress string
}

func main() {
	flag.Usage = func() {
		fmt.Fprintf(os.Stderr, "usage:  %s [options]\n", os.Args[0])
		flag.PrintDefaults()
	}

	flag.StringVar(&options.listenAddress, "listen", "127.0.0.1:15432", "Proxy listen address")
	flag.StringVar(&options.remoteAddress, "remote", "127.0.0.1:5432", "Remote PostgreSQL server address")
	flag.Parse()

	lc := &net.ListenConfig{}
	ln, err := lc.Listen(context.Background(), "tcp", options.listenAddress)
	if err != nil {
		log.Fatal(err)
	}
	defer ln.Close()

	log.Printf("pgmockproxy listening on %s, forwarding to %s", options.listenAddress, options.remoteAddress)

	for {
		clientConn, err := ln.Accept()
		if err != nil {
			log.Printf("Accept error: %v", err)
			continue
		}

		go handleConnection(clientConn)
	}
}

func handleConnection(clientConn net.Conn) {
	defer clientConn.Close()

	listenNetwork := "tcp"
	if _, err := os.Stat(options.remoteAddress); err == nil {
		listenNetwork = "unix"
	}

	dialer := &net.Dialer{}
	serverConn, err := dialer.DialContext(context.Background(), listenNetwork, options.remoteAddress)
	if err != nil {
		log.Printf("Failed to connect to server: %v", err)
		return
	}
	defer serverConn.Close()

	proxy := NewProxy(clientConn, serverConn)
	err = proxy.Run()
	if err != nil {
		log.Printf("Proxy error: %v", err)
	}
}
