// Package controller exposes Twelve Data credit usage over HTTP.
package controller

import (
	"net/http"

	"github.com/gin-gonic/gin"

	"github.com/naeemnh/12data/internal/twelvedata"
)

// Controller handles GET /credits.
type Controller struct {
	usage func() twelvedata.Usage
}

// New returns a controller reporting usage.
func New(usage func() twelvedata.Usage) *Controller { return &Controller{usage: usage} }

// Register mounts the routes on r.
func (ctl *Controller) Register(r gin.IRouter) {
	r.GET("/credits", func(c *gin.Context) { c.JSON(http.StatusOK, ctl.usage()) })
}
