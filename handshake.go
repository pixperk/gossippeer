package main

type HandShakeFunc func(Peer) error

func NOPHandshakeFunc(Peer) error { return nil }
