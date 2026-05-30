package main

import (
	"log"

	"distdb/internal/app"
)

func main() {
	cfg, err := app.LoadConfig("master")
	if err != nil {
		log.Fatal(err)
	}

	server, err := app.NewServer(cfg)
	if err != nil {
		log.Fatal(err)
	}

	log.Fatal(server.Start())
}
