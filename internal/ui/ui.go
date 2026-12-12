// Package ui serves the trader dashboard from the engine binary.
package ui

import (
	"embed"
	"net/http"

	"github.com/gin-gonic/gin"
)

//go:embed index.html
var index []byte

//go:embed assets
var files embed.FS

// Register serves the dashboard at / and its assets.
func Register(r gin.IRouter) {
	r.GET("/", func(c *gin.Context) {
		c.Data(http.StatusOK, "text/html; charset=utf-8", index)
	})
	r.StaticFileFS("/ui/dashboard.js", "assets/dashboard.js", http.FS(files))
	r.StaticFileFS("/ui/dashboard.css", "assets/dashboard.css", http.FS(files))
}
