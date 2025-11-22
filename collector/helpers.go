package collector

import (
	"regexp"
	"strings"
)

// boolToFloat converts "yes"/"no" to 1/0
func boolToFloat(val string) float64 {
	if val == "yes" {
		return 1
	}
	if val == "client" {
		return 1
	}
	return 0
}

// camelToSnake converts CamelCase or camelCase to snake_case
func camelToSnake(s string) string {
	// Insert underscore before all caps that follow a lowercase or number
	re := regexp.MustCompile(`([a-z0-9])([A-Z])`)
	snake := re.ReplaceAllString(s, `${1}_${2}`)
	return strings.ToLower(snake)
}
