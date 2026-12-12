// Package server builds the HTTP router with an explicit middleware chain.
package server

import (
	_ "embed"
	"log/slog"
	"net/http"
	"time"

	"github.com/gin-gonic/gin"

	"github.com/naeemnh/12data/internal/httpx"
	"github.com/naeemnh/12data/internal/ui"
)

//go:embed openapi.yaml
var openapi []byte

const maxBodyBytes = 8 << 20

// Controller mounts its routes on a router.
type Controller interface {
	Register(r gin.IRouter)
}

// New returns the engine's router.
func New(log *slog.Logger, controllers ...Controller) *gin.Engine {
	gin.SetMode(gin.ReleaseMode)
	r := gin.New()
	r.Use(
		recovery(log),
		requestLog(log),
		limitBody(maxBodyBytes),
	)
	r.NoRoute(func(c *gin.Context) {
		httpx.Error(c, http.StatusNotFound, "no such endpoint; see GET /openapi.yaml")
	})
	ui.Register(r)
	r.GET("/healthz", func(c *gin.Context) { c.JSON(http.StatusOK, gin.H{"status": "ok"}) })
	r.GET("/openapi.yaml", func(c *gin.Context) { c.Data(http.StatusOK, "application/yaml", openapi) })
	for _, ctl := range controllers {
		ctl.Register(r)
	}
	return r
}

func recovery(log *slog.Logger) gin.HandlerFunc {
	return gin.CustomRecovery(func(c *gin.Context, err any) {
		log.ErrorContext(c.Request.Context(), "panic", "err", err, "path", c.Request.URL.Path)
		httpx.Error(c, http.StatusInternalServerError, "internal error")
	})
}

func requestLog(log *slog.Logger) gin.HandlerFunc {
	return func(c *gin.Context) {
		start := time.Now()
		c.Next()
		log.LogAttrs(c.Request.Context(), slog.LevelDebug, "request",
			slog.String("method", c.Request.Method),
			slog.String("path", c.Request.URL.Path),
			slog.Int("status", c.Writer.Status()),
			slog.Duration("took", time.Since(start)),
		)
	}
}

func limitBody(n int64) gin.HandlerFunc {
	return func(c *gin.Context) {
		c.Request.Body = http.MaxBytesReader(c.Writer, c.Request.Body, n)
		c.Next()
	}
}
