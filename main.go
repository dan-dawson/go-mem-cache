package main

import (
	"context"
	"go-cache/cache"
	"os/signal"
	"syscall"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	c := cache.New()
	go c.StartCache(ctx)

	<-ctx.Done()
}
