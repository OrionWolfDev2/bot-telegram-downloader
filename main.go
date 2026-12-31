// bot-telegram-downloader — edición gotd de alta velocidad
//
// Bot que, ante un enlace t.me/<chat>/<id>, descarga el archivo del
// mensaje con la cuenta usuario (descarga paralela) y lo publica en el
// chat del enlace subiéndolo con el bot (subida paralela entrelazada con
// la descarga, progreso futurista en tiempo real).
package main

import (
	"context"
	"fmt"
	"os"
	"os/signal"
	"syscall"
	"time"

	"golang.org/x/sync/errgroup"

	"github.com/gotd/td/telegram"
	"github.com/gotd/td/telegram/bot"
	"github.com/gotd/td/tg"

	"github.com/OrionWolfDev2/bot-telegram-downloader/internal/config"
	"github.com/OrionWolfDev2/bot-telegram-downloader/internal/tgsession"
	"github.com/OrionWolfDev2/bot-telegram-downloader/internal/transfer"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintf(os.Stderr, "❌ error fatal: %v\n", err)
		os.Exit(1)
	}
}

func run() error {
	cfg := config.Load()
	if err := cfg.Validate(); err != nil {
		return err
	}

	ctx, stop := signal.NotifyContext(context.Background(),
		os.Interrupt, syscall.SIGTERM)
	defer stop()

	// Cuenta usuario (descarga): sesión desde el string (Telethon o gotd).
	userStorage, err := tgsession.StoreInto(ctx, cfg.USERSession)
	if err != nil {
		return fmt.Errorf("cargar USER_SESSION: %w", err)
	}
	userClient := telegram.NewClient(cfg.APIID, cfg.APIHash, telegram.Options{
		SessionStorage: userStorage,
		NoUpdates:      true,
	})

	// Bot (recibe enlaces, sube y publica) con bootstrap completo:
	// sesión en SessionDir, updates manager y peer manager.
	dispatcher := tg.NewUpdateDispatcher()
	b, err := bot.New(cfg.APIID, cfg.APIHash, cfg.BOTToken, bot.Options{
		Dir:     cfg.SessionDir,
		Handler: dispatcher,
	})
	if err != nil {
		return fmt.Errorf("crear bot: %w", err)
	}

	engine := transfer.New(cfg, userClient, b)
	dispatcher.OnNewMessage(engine.HookNewMessage())
	dispatcher.OnNewChannelMessage(engine.HookNewChannelMessage())

	fmt.Printf("🚀 bot-telegram-downloader · gotd turbo\n")
	fmt.Printf("   descarga: %d streams · subida: %d partes/%d conns · ventana %d×512KB\n",
		cfg.DLThreads, cfg.ULThreads, cfg.ULPool, cfg.WindowSlots)
	fmt.Printf("   límite simultáneas: %d · progreso cada %s\n",
		cfg.MaxTransfers, cfg.ProgressEvery)

	g, gctx := errgroup.WithContext(ctx)

	// Cliente usuario: conectar, validar sesión y cachear diálogos.
	g.Go(func() error {
		return userClient.Run(gctx, func(ctx context.Context) error {
			if err := engine.InitUser(ctx); err != nil {
				return err
			}
			<-ctx.Done()
			return nil
		})
	})

	// Bot: iniciar sesión y procesar updates hasta que pare.
	g.Go(func() error {
		if err := b.Start(gctx); err != nil {
			return fmt.Errorf("iniciar bot: %w", err)
		}
		defer func() { _ = b.Close() }()
		me := b.Self()
		fmt.Printf("🤖 bot conectado: @%s\n", me.Username)
		return b.Wait(gctx)
	})

	err = g.Wait()
	if err == context.Canceled || err == context.DeadlineExceeded {
		return nil
	}
	// errgroup cancela el par cuando uno falla: shutdown limpio.
	if gctx.Err() != nil && err != nil {
		fmt.Fprintf(os.Stderr, "⚠️ %v\n", err)
		return nil
	}
	return err
}

var _ = time.Now // keep import si se quita el uso
