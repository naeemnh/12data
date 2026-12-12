// Package httpx holds the JSON conventions every endpoint shares.
package httpx

import (
	"time"

	"github.com/gin-gonic/gin"
)

// TimeLayout is RFC 3339 in UTC with milliseconds: 2026-12-12T15:00:00.480Z.
const TimeLayout = "2006-01-02T15:04:05.000Z"

// Time formats t for responses.
func Time(t time.Time) string { return t.UTC().Format(TimeLayout) }

// Error writes {"error": msg} and stops the handler chain.
func Error(c *gin.Context, status int, msg string) {
	c.AbortWithStatusJSON(status, gin.H{"error": msg})
}
