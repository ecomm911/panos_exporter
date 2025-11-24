package collector

import (
	"context"
	"fmt"

	"github.com/jenningsloy318/panos_exporter/panos"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/common/log"
)

type EnvironmentalsCollector struct {
	ctx         context.Context
	panosClient *panos.PaloAlto
	namespace   string

	up *prometheus.Desc

	statusMetrics map[string]*prometheus.Desc

	collectorScrapeStatus *prometheus.GaugeVec
}

func NewEnvironmentalsCollector(ctx context.Context, namespace string, panosClient *panos.PaloAlto) *EnvironmentalsCollector {
	labelNames := []string{"slot", "description"}

	c := &EnvironmentalsCollector{
		ctx:         ctx,
		panosClient: panosClient,
		namespace:   namespace,

		up: prometheus.NewDesc(
			prometheus.BuildFQName(namespace, "environmentals", "up"),
			"Was the environmentals scrape successful",
			nil, nil,
		),

		statusMetrics: make(map[string]*prometheus.Desc),

		collectorScrapeStatus: prometheus.NewGaugeVec(
			prometheus.GaugeOpts{
				Namespace: namespace,
				Name:      "collector_scrape_status",
				Help:      "collector_scrape_status",
			},
			[]string{"collector"},
		),
	}

	// Metric names include type prefix
	metricDefs := map[string][]string{
		"thermal":      {"degrees", "min", "max", "alarm"},
		"fan":          {"rpm", "min", "alarm"},
		"power":        {"volts", "min", "max", "alarm"},
		"power_supply": {"inserted", "min", "alarm"},
	}

	for typ, fields := range metricDefs {
		for _, f := range fields {
			name := fmt.Sprintf("%s_%s", typ, f)
			c.statusMetrics[name] = prometheus.NewDesc(
				prometheus.BuildFQName(namespace, "environmentals", name),
				fmt.Sprintf("%s field %s", typ, f),
				labelNames, nil,
			)
		}
	}

	return c
}

func (c *EnvironmentalsCollector) Describe(ch chan<- *prometheus.Desc) {
	ch <- c.up
	for _, d := range c.statusMetrics {
		ch <- d
	}
	c.collectorScrapeStatus.Describe(ch)
}

func (c *EnvironmentalsCollector) Collect(ch chan<- prometheus.Metric) {
	cctx, cancel := context.WithCancel(c.ctx)
	defer cancel()

	env, err := c.panosClient.GetEnvironmentals(cctx)
	if err != nil {
		log.Errorf("Error fetching environmentals info: %v", err)
		ch <- prometheus.MustNewConstMetric(c.up, prometheus.GaugeValue, 0)
		return
	}

	ch <- prometheus.MustNewConstMetric(c.up, prometheus.GaugeValue, 1)

	seen := make(map[string]bool)

	// Thermal
	for _, e := range env.Result.Thermal.Slot1.Entries {
		key := e.Slot + "|" + e.Description
		if seen[key] {
			continue
		}
		seen[key] = true
		labels := []string{e.Slot, e.Description}

		ch <- prometheus.MustNewConstMetric(c.statusMetrics["thermal_alarm"], prometheus.GaugeValue, boolToFloat(e.Alarm), labels...)
		ch <- prometheus.MustNewConstMetric(c.statusMetrics["thermal_degrees"], prometheus.GaugeValue, e.DegreesC, labels...)
		ch <- prometheus.MustNewConstMetric(c.statusMetrics["thermal_min"], prometheus.GaugeValue, e.Min, labels...)
		ch <- prometheus.MustNewConstMetric(c.statusMetrics["thermal_max"], prometheus.GaugeValue, e.Max, labels...)
	}

	// Fan
	for _, e := range env.Result.Fan.Slot1.Entries {
		key := e.Slot + "|" + e.Description
		if seen[key] {
			continue
		}
		seen[key] = true
		labels := []string{e.Slot, e.Description}

		ch <- prometheus.MustNewConstMetric(c.statusMetrics["fan_alarm"], prometheus.GaugeValue, boolToFloat(e.Alarm), labels...)
		ch <- prometheus.MustNewConstMetric(c.statusMetrics["fan_rpm"], prometheus.GaugeValue, e.RPMs, labels...)
		ch <- prometheus.MustNewConstMetric(c.statusMetrics["fan_min"], prometheus.GaugeValue, e.Min, labels...)
	}

	// Power
	for _, e := range env.Result.Power.Slot1.Entries {
		key := e.Slot + "|" + e.Description
		if seen[key] {
			continue
		}
		seen[key] = true
		labels := []string{e.Slot, e.Description}

		ch <- prometheus.MustNewConstMetric(c.statusMetrics["power_alarm"], prometheus.GaugeValue, boolToFloat(e.Alarm), labels...)
		ch <- prometheus.MustNewConstMetric(c.statusMetrics["power_volts"], prometheus.GaugeValue, e.Volts, labels...)
		ch <- prometheus.MustNewConstMetric(c.statusMetrics["power_min"], prometheus.GaugeValue, e.Min, labels...)
		ch <- prometheus.MustNewConstMetric(c.statusMetrics["power_max"], prometheus.GaugeValue, e.Max, labels...)
	}

	// Power Supply
	for _, e := range env.Result.PowerSupply.Slot1.Entries {
		key := e.Slot + "|" + e.Description
		if seen[key] {
			continue
		}
		seen[key] = true
		labels := []string{e.Slot, e.Description}

		ch <- prometheus.MustNewConstMetric(c.statusMetrics["power_supply_alarm"], prometheus.GaugeValue, boolToFloat(e.Alarm), labels...)
		ch <- prometheus.MustNewConstMetric(c.statusMetrics["power_supply_inserted"], prometheus.GaugeValue, boolToFloat(e.Inserted), labels...)
		ch <- prometheus.MustNewConstMetric(c.statusMetrics["power_supply_min"], prometheus.GaugeValue, boolToFloat(e.Min), labels...)
	}

	c.collectorScrapeStatus.WithLabelValues("environmentals").Set(1)
	c.collectorScrapeStatus.Collect(ch)
}
