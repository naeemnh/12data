// Package controller exposes the stream engine over HTTP.
package controller

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"net/http"
	"time"

	"github.com/gin-gonic/gin"

	"github.com/naeemnh/12data/app/stream"
	"github.com/naeemnh/12data/internal/httpx"
)

const maxTicksPerRequest = 10_000

// Processor applies ticks; it is the same path the WebSocket feed uses.
type Processor interface {
	Process(ctx context.Context, ticks []stream.Tick) error
}

// EvalController handles POST /eval/ticks.
type EvalController struct {
	engine Processor
	token  string
	log    *slog.Logger
}

// NewEval returns a controller that accepts requests bearing token.
func NewEval(engine Processor, token string, log *slog.Logger) *EvalController {
	return &EvalController{engine: engine, token: token, log: log}
}

// Register mounts the routes on r.
func (ctl *EvalController) Register(r gin.IRouter) {
	r.POST("/eval/ticks", ctl.authorize, ctl.ticks)
}

func (ctl *EvalController) authorize(c *gin.Context) {
	if ctl.token == "" {
		httpx.Error(c, http.StatusUnauthorized, "eval ticks are disabled: the engine has no EVAL_TOKEN configured")
		return
	}
	want := "Bearer " + ctl.token
	if subtle.ConstantTimeCompare([]byte(c.GetHeader("Authorization")), []byte(want)) != 1 {
		httpx.Error(c, http.StatusUnauthorized, "missing or wrong Authorization header: send Authorization: Bearer TOKEN with the eval token")
		return
	}
	c.Next()
}

type tickJSON struct {
	Symbol    string   `json:"symbol"`
	Price     *float64 `json:"price"`
	Timestamp string   `json:"timestamp"`
}

func (ctl *EvalController) ticks(c *gin.Context) {
	var req struct {
		Ticks []tickJSON `json:"ticks"`
	}
	if err := json.NewDecoder(c.Request.Body).Decode(&req); err != nil {
		httpx.Error(c, http.StatusBadRequest, "request body is not valid JSON: "+err.Error())
		return
	}
	ticks, err := parseTicks(req.Ticks)
	if err != nil {
		httpx.Error(c, http.StatusBadRequest, err.Error())
		return
	}
	if err := ctl.engine.Process(c.Request.Context(), ticks); err != nil {
		var order *stream.OrderError
		if errors.As(err, &order) {
			httpx.Error(c, http.StatusBadRequest, order.Error())
			return
		}
		ctl.log.ErrorContext(c.Request.Context(), "process eval ticks", "err", err)
		httpx.Error(c, http.StatusInternalServerError, "internal error")
		return
	}
	c.JSON(http.StatusOK, gin.H{"accepted": len(ticks)})
}

func parseTicks(in []tickJSON) ([]stream.Tick, error) {
	if len(in) > maxTicksPerRequest {
		return nil, fmt.Errorf("ticks: %d ticks in one request; send at most %d", len(in), maxTicksPerRequest)
	}
	out := make([]stream.Tick, 0, len(in))
	for i, t := range in {
		if !stream.IsEval(t.Symbol) {
			return nil, fmt.Errorf("ticks[%d].symbol: %q is not an eval symbol; eval ticks use symbols starting with %q", i, t.Symbol, stream.EvalPrefix)
		}
		if t.Price == nil || math.IsNaN(*t.Price) || math.IsInf(*t.Price, 0) {
			return nil, fmt.Errorf("ticks[%d].price: must be a number", i)
		}
		at, err := time.Parse(time.RFC3339Nano, t.Timestamp)
		if err != nil {
			return nil, fmt.Errorf("ticks[%d].timestamp: must be RFC 3339, for example 2026-12-12T15:00:00.120Z", i)
		}
		out = append(out, stream.Tick{Symbol: t.Symbol, Price: *t.Price, Time: at.UTC()})
	}
	return out, nil
}
