// Package controller exposes rules over HTTP.
package controller

import (
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"

	"github.com/gin-gonic/gin"

	"github.com/naeemnh/12data/app/rule"
	"github.com/naeemnh/12data/app/rule/service"
	"github.com/naeemnh/12data/internal/httpx"
)

// Controller handles /users/{user_id}/rules.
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
	r.POST("/users/:user_id/rules", ctl.create)
	r.GET("/users/:user_id/rules", ctl.list)
	r.DELETE("/users/:user_id/rules/:rule_id", ctl.delete)
}

type ruleJSON struct {
	RuleID    string          `json:"rule_id"`
	Name      string          `json:"name"`
	Symbols   []string        `json:"symbols"`
	Condition json.RawMessage `json:"condition"`
	CreatedAt string          `json:"created_at"`
}

func toJSON(r *rule.Rule) ruleJSON {
	return ruleJSON{
		RuleID:    r.ID,
		Name:      r.Name,
		Symbols:   r.Symbols,
		Condition: r.Condition,
		CreatedAt: httpx.Time(r.CreatedAt),
	}
}

func (ctl *Controller) create(c *gin.Context) {
	body, err := io.ReadAll(c.Request.Body)
	if err != nil {
		httpx.Error(c, http.StatusBadRequest, "could not read the request body")
		return
	}
	var d rule.Draft
	if err := json.Unmarshal(body, &d); err != nil {
		httpx.Error(c, http.StatusBadRequest, describeJSONError(err))
		return
	}
	r, err := ctl.svc.Create(c.Request.Context(), c.Param("user_id"), d)
	if err != nil {
		ctl.fail(c, err)
		return
	}
	c.JSON(http.StatusCreated, gin.H{"rule_id": r.ID})
}

func (ctl *Controller) list(c *gin.Context) {
	rules, err := ctl.svc.List(c.Request.Context(), c.Param("user_id"))
	if err != nil {
		ctl.fail(c, err)
		return
	}
	out := make([]ruleJSON, 0, len(rules))
	for _, r := range rules {
		out = append(out, toJSON(r))
	}
	c.JSON(http.StatusOK, gin.H{"rules": out})
}

func (ctl *Controller) delete(c *gin.Context) {
	if err := ctl.svc.Delete(c.Request.Context(), c.Param("user_id"), c.Param("rule_id")); err != nil {
		ctl.fail(c, err)
		return
	}
	c.Status(http.StatusNoContent)
}

func (ctl *Controller) fail(c *gin.Context, err error) {
	var verr *rule.ValidationError
	switch {
	case errors.As(err, &verr):
		httpx.Error(c, http.StatusBadRequest, verr.Error())
	case errors.Is(err, rule.ErrNotFound):
		httpx.Error(c, http.StatusNotFound, "rule not found for this user")
	default:
		ctl.log.ErrorContext(c.Request.Context(), "rule request failed", "err", err)
		httpx.Error(c, http.StatusInternalServerError, "internal error")
	}
}

func describeJSONError(err error) string {
	var typeErr *json.UnmarshalTypeError
	if errors.As(err, &typeErr) && typeErr.Field != "" {
		return typeErr.Field + ": must be " + jsonType(typeErr.Type.Kind().String())
	}
	return "request body is not valid JSON: " + err.Error()
}

func jsonType(kind string) string {
	switch kind {
	case "slice":
		return "an array"
	case "string":
		return "a string"
	default:
		return "a " + kind
	}
}
