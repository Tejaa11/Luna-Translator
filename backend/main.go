package main

import (
	"context"
	"log"
	"net/http"
	"os"
	"os/signal"
	"simultrans/community"
	"syscall"
	"time"
)

func main() {
	app, err := community.New(community.FromEnv())
	if err != nil {
		log.Fatal(err)
	}
	server := &http.Server{Addr: ":8080", Handler: app, ReadHeaderTimeout: 10 * time.Second, IdleTimeout: 2 * time.Minute}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	go app.MaintainArchives(ctx)
	failed := make(chan error, 1)
	go func() { failed <- server.ListenAndServe() }()
	log.Print("Luna Translator community backend listening on :8080")
	select {
	case err := <-failed:
		if err != http.ErrServerClosed {
			log.Fatal(err)
		}
	case <-ctx.Done():
		shutdown, cancel := context.WithTimeout(context.Background(), 25*time.Second)
		defer cancel()
		drained := app.DrainSockets()
		if err := server.Shutdown(shutdown); err != nil {
			log.Printf("HTTP shutdown: %v", err)
		}
		select {
		case <-drained:
		case <-shutdown.Done():
			log.Print("WebSocket shutdown timed out")
		}
	}
}
