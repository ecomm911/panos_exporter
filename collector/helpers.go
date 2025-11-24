package collector

func boolToFloat(val string) float64 {
	if val == "True" || val == "yes" || val == "client" {
		return 1
	}
	return 0
}
