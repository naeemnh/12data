// Package controller exposes alerts over HTTP.
package controller

import (
	"context"
	"log/slog"
	"net/http"
	"strconv"
	"time"

	"github.com/gin-gonic/gin"

	"github.com/naeemnh/12data/app/alert"
	"github.com/naeemnh/12data/internal/httpx"
)

// Reader lists alerts.
type Reader interface {
	ListByUser(ctx context.Context, userID string, since time.Time) ([]alert.Alert, error)
}

// Controller handles /users/{user_id}/alerts.
type Controller struct {
	alerts Reader
	log    *slog.Logger
}

// New returns a controller reading from alerts.
func New(alerts Reader, log *slog.Logger) *Controller {
	return &Controller{alerts: alerts, log: log}
}

// Register mounts the routes on r.
func (ctl *Controller) Register(r gin.IRouter) {
	r.GET("/users/:user_id/alerts", ctl.list)
}

type alertJSON struct {
	AlertID     string             `json:"alert_id"`
	RuleID      string             `json:"rule_id"`
	Symbol      string             `json:"symbol"`
	TriggeredAt string             `json:"triggered_at"`
	DetectedAt  string             `json:"detected_at"`
	Values      map[string]float64 `json:"values"`
}

func (ctl *Controller) list(c *gin.Context) {
	since, err := parseSince(c.Query("since"))
	if err != nil {
		httpx.Error(c, http.StatusBadRequest, "since: must be an RFC 3339 time such as 2026-12-12T15:00:00Z, or unix seconds")
		return
	}
	alerts, err := ctl.alerts.ListByUser(c.Request.Context(), c.Param("user_id"), since)
	if err != nil {
		ctl.log.ErrorContext(c.Request.Context(), "list alerts", "err", err)
		httpx.Error(c, http.StatusInternalServerError, "internal error")
		return
	}
	out := make([]alertJSON, 0, len(alerts))
	for _, a := range alerts {
		out = append(out, alertJSON{
			AlertID:     a.ID,
			RuleID:      a.RuleID,
			Symbol:      a.Symbol,
			TriggeredAt: httpx.Time(a.TriggeredAt),
			DetectedAt:  httpx.Time(a.DetectedAt),
			Values:      a.Values,
		})
	}
	c.JSON(http.StatusOK, gin.H{"alerts": out})
}

func parseSince(s string) (time.Time, error) {
	if s == "" {
		return time.Time{}, nil
	}
	if t, err := time.Parse(time.RFC3339Nano, s); err == nil {
		return t, nil
	}
	n, err := strconv.ParseInt(s, 10, 64)
	if err != nil {
		return time.Time{}, err
	}
	return time.Unix(n, 0), nil
}
