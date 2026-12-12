// Package controller exposes the daily backtest over HTTP.
package controller

import (
	"errors"
	"log/slog"
	"net/http"
	"strconv"

	"github.com/gin-gonic/gin"

	"github.com/naeemnh/12data/app/daily/service"
	"github.com/naeemnh/12data/app/rule"
	"github.com/naeemnh/12data/internal/httpx"
)

const defaultDays = 30

// Controller handles /users/{user_id}/rules/{rule_id}/backtest.
type Controller struct {
	svc *service.Service
	log *slog.Logger
}

// New returns a controller backed by svc.
func New(svc *service.Service, log *slog.Logger) *Controller {
	return &Controller{svc: svc, log: log}
}

// Register mounts the routes on r.
func (ctl *Controller) Register(r gin.IRouter) {
	r.GET("/users/:user_id/rules/:rule_id/backtest", ctl.backtest)
}

func (ctl *Controller) backtest(c *gin.Context) {
	days := defaultDays
	if q, ok := c.GetQuery("days"); ok {
		n, err := strconv.Atoi(q)
		if err != nil {
			httpx.Error(c, http.StatusBadRequest, "days: must be a whole number of trading days, for example ?days=30")
			return
		}
		days = n
	}
	alerts, err := ctl.svc.Backtest(c.Request.Context(), c.Param("user_id"), c.Param("rule_id"), days)
	var verr *rule.ValidationError
	switch {
	case err == nil:
		c.JSON(http.StatusOK, gin.H{"alerts": alerts})
	case errors.As(err, &verr):
		httpx.Error(c, http.StatusBadRequest, verr.Error())
	case errors.Is(err, rule.ErrNotFound):
		httpx.Error(c, http.StatusNotFound, "rule not found for this user")
	default:
		ctl.log.ErrorContext(c.Request.Context(), "backtest failed", "err", err)
		httpx.Error(c, http.StatusBadGateway, "could not fetch daily data from Twelve Data; try again shortly")
	}
}
