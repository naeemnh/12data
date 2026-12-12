package cmd

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"sync"
	"time"

	"github.com/spf13/cobra"

	alertcontroller "github.com/naeemnh/12data/app/alert/controller"
	alertrepository "github.com/naeemnh/12data/app/alert/repository"
	creditcontroller "github.com/naeemnh/12data/app/credit/controller"
	dailycontroller "github.com/naeemnh/12data/app/daily/controller"
	dailyrepository "github.com/naeemnh/12data/app/daily/repository"
	dailyservice "github.com/naeemnh/12data/app/daily/service"
	dailyworker "github.com/naeemnh/12data/app/daily/worker"
	newsworker "github.com/naeemnh/12data/app/news/worker"
	rulecontroller "github.com/naeemnh/12data/app/rule/controller"
	rulerepository "github.com/naeemnh/12data/app/rule/repository"
	ruleservice "github.com/naeemnh/12data/app/rule/service"
	streamcontroller "github.com/naeemnh/12data/app/stream/controller"
	streamrepository "github.com/naeemnh/12data/app/stream/repository"
	streamservice "github.com/naeemnh/12data/app/stream/service"
	streamworker "github.com/naeemnh/12data/app/stream/worker"
	"github.com/naeemnh/12data/internal/config"
	"github.com/naeemnh/12data/internal/database"
	"github.com/naeemnh/12data/internal/server"
	"github.com/naeemnh/12data/internal/twelvedata"
)

func newServeCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "serve",
		Short: "Run the HTTP API and the stream engine",
		RunE: func(cmd *cobra.Command, _ []string) error {
			return serve(cmd.Context(), config.FromEnv())
		},
	}
}

func serve(ctx context.Context, cfg config.Config) error {
	log := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: cfg.LogLevel}))
	slog.SetDefault(log)

	db, err := database.Open(ctx, cfg.DBPath)
	if err != nil {
		return err
	}
	defer func() { _ = db.Close() }()

	alerts := alertrepository.New(db)
	rules := rulerepository.New(db)
	engine := streamservice.New(streamrepository.New(db, alerts), log)
	// One limiter for every Twelve Data call the engine makes, and one daily
	// data source, so backtests and live daily rules share cached responses.
	api := twelvedata.New(twelvedata.BaseURL, cfg.TwelveDataAPIKey, twelvedata.NewLimiter(twelvedata.CreditsPerMinute))
	dailySource := dailyrepository.New(api)
	backtest := dailyservice.New(rules, dailySource)
	offStream := dailyrepository.NewStore(db, alerts)
	dailyRules := dailyworker.New(dailySource, offStream, api.Usage, log)
	// News polls each symbol at most every 5 minutes, on at most 60 of the
	// 610 credits a minute.
	newsRules := newsworker.New(api, offStream, 5*time.Minute, 60, log)
	ruleSvc := ruleservice.New(rules, engine, dailyRules, newsRules)

	all, err := rules.All(ctx)
	if err != nil {
		return fmt.Errorf("load rules: %w", err)
	}
	if err := engine.Load(ctx, all); err != nil {
		return err
	}
	if err := dailyRules.Load(ctx, all); err != nil {
		return fmt.Errorf("load daily rules: %w", err)
	}
	if err := newsRules.Load(ctx, all); err != nil {
		return fmt.Errorf("load news rules: %w", err)
	}
	log.Info("engine loaded", "rules", len(all), "symbols", len(engine.Symbols()))

	feedCtx, stopFeed := context.WithCancel(ctx)
	var workers sync.WaitGroup
	defer func() {
		stopFeed()
		workers.Wait()
	}()
	if cfg.TwelveDataAPIKey == "" {
		log.Warn("TWELVE_DATA_API_KEY is not set: the live feed is off, only eval ticks reach the engine")
	} else {
		feed, err := streamworker.New(cfg.TwelveDataWSURL, cfg.TwelveDataAPIKey, engine, log)
		if err != nil {
			return err
		}
		workers.Go(func() { engine.RunWarmup(feedCtx, api) })
		workers.Go(func() { feed.Run(feedCtx) })
		workers.Go(func() { dailyRules.Run(feedCtx) })
		workers.Go(func() { newsRules.Run(feedCtx) })
	}

	srv := &http.Server{
		Addr: cfg.Addr,
		Handler: server.New(log,
			rulecontroller.New(ruleSvc, log),
			alertcontroller.New(alerts, log),
			streamcontroller.NewEval(engine, log),
			dailycontroller.New(backtest, log),
			creditcontroller.New(api.Usage),
		),
		ReadHeaderTimeout: 10 * time.Second,
	}
	errc := make(chan error, 1)
	go func() {
		log.Info("listening", "addr", cfg.Addr)
		errc <- srv.ListenAndServe()
	}()

	select {
	case err := <-errc:
		return err
	case <-ctx.Done():
	}
	log.Info("shutting down")
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := srv.Shutdown(shutdownCtx); err != nil && !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return nil
}
