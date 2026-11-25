package main

import (
	"flag"
	"log"
	"log/slog"
	"net/http"
	"os"
	"time"

	"opgraph/api"
	"opgraph/scheduler"
)

func main() {
	var addr string
	var dataDir string
	flag.StringVar(&addr, "listen", "127.0.0.1:8084", "HTTP listen address")
	flag.StringVar(&dataDir, "data", "./var", "durable state and isolated resource directory")
	flag.Parse()
	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	engine, err := scheduler.Open(dataDir, nil)
	if err != nil {
		log.Fatal(err)
	}
	server := &http.Server{Addr: addr, Handler: api.New(engine, logger).Handler(), ReadHeaderTimeout: 5 * time.Second, IdleTimeout: 60 * time.Second}
	logger.Info("opgraph listening", "address", addr, "data_dir", dataDir)
	if err := server.ListenAndServe(); err != nil && err != http.ErrServerClosed {
		log.Fatal(err)
	}
}
