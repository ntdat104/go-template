package main

import (
	"context"
	"os"
	"os/signal"
	"syscall"

	"github.com/sirupsen/logrus"

	"github.com/ntdat104/go-template/internal/app"
	"github.com/ntdat104/go-template/internal/config"
	"github.com/ntdat104/go-template/internal/platform/logger"
)

var version = "dev"

func main() {
	if err := run(); err != nil {
		logrus.WithError(err).Error("application stopped with error")
		os.Exit(1)
	}
}

func run() error {
	cfg, err := config.Load()
	if err != nil {
		return err
	}
	log := logger.New(cfg.Log.Level, cfg.Log.Format, cfg.App.Name, cfg.App.Env).WithField("version", version)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	a, err := app.New(ctx, cfg, log)
	if err != nil {
		return err
	}
	return a.Run(ctx)
}
