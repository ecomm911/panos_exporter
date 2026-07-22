package collector

import (
	"context"
	"fmt"
	"net"
	"strings"

	"github.com/jenningsloy318/panos_exporter/panos"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/common/log"
)

// BgpCollector collects BGP metrics.
type BgpCollector struct {
	ctx         context.Context
	panosClient *panos.PaloAlto

	sessionUp *prometheus.Desc
	info      *prometheus.Desc

	numericMetrics map[string]*prometheus.Desc
	boolMetrics    map[string]*prometheus.Desc

	collectorScrapeStatus *prometheus.GaugeVec
}

// NewBGPCollector creates a new collector.
func NewBGPCollector(ctx context.Context, namespace string, panosClient *panos.PaloAlto) *BgpCollector {
	labelNames := []string{"peer", "peer_address", "local_address", "remote_as", "vr", "peer_group"}

	c := &BgpCollector{
		ctx:         ctx,
		panosClient: panosClient,
		sessionUp: prometheus.NewDesc(
			prometheus.BuildFQName(namespace, "bgp", "session_up"),
			"BGP session is established",
			labelNames, nil,
		),
		info: prometheus.NewDesc(
			prometheus.BuildFQName(namespace, "bgp", "info"),
			"BGP peer information",
			append(labelNames, "status", "peering_type", "peer_router_id"),
			nil,
		),
		numericMetrics: make(map[string]*prometheus.Desc),
		boolMetrics:    make(map[string]*prometheus.Desc),
		collectorScrapeStatus: prometheus.NewGaugeVec(
			prometheus.GaugeOpts{
				Namespace: namespace,
				Name:      "collector_scrape_status",
				Help:      "collector_scrape_status",
			}, []string{"collector"},
		),
	}

	numericFields := []string{
		"MsgUpdateIn", "MsgUpdateOut", "MsgTotalIn", "MsgTotalOut",
		"LastUpdateAge", "StatusFlapCounts", "EstablishedCounts",
		"ORFEntryReceived", "HoldTime", "Keepalive", "ConnectRetryInterval",
		"OpenDelay", "IdleHold", "PrefixLimit",
	}
	for _, f := range numericFields {
		snake := camelToSnake(f)
		c.numericMetrics[f] = prometheus.NewDesc(
			prometheus.BuildFQName(namespace, "bgp", snake),
			fmt.Sprintf("BGP numeric metric %s", snake),
			labelNames, nil,
		)
	}

	prefixMetricFields := []string{
		"PrefixIncomingTotal", "PrefixIncomingAccepted", "PrefixIncomingRejected",
		"PrefixPolicyRejected", "PrefixOutgoingTotal", "PrefixOutgoingAdvertised",
	}
	for _, f := range prefixMetricFields {
		snake := camelToSnake(f)
		c.numericMetrics[f] = prometheus.NewDesc(
			prometheus.BuildFQName(namespace, "bgp", snake),
			fmt.Sprintf("BGP prefix counter %s", snake),
			append(labelNames, "afi_safi"),
			nil,
		)
	}

	boolFields := []string{
		"PasswordSet", "Passive", "RemovePrivateAS",
		"NexthopSelf", "NexthopThirdparty", "NexthopPeer",
		"SameConfederation", "AggregateConfedAS", "ReflectorClient",
	}
	for _, f := range boolFields {
		snake := camelToSnake(f)
		c.boolMetrics[f] = prometheus.NewDesc(
			prometheus.BuildFQName(namespace, "bgp", snake),
			fmt.Sprintf("BGP boolean metric %s", snake),
			labelNames, nil,
		)
	}

	return c
}

// Describe sends all metric descriptors to Prometheus.
func (c *BgpCollector) Describe(ch chan<- *prometheus.Desc) {
	ch <- c.sessionUp
	ch <- c.info

	for _, desc := range c.numericMetrics {
		ch <- desc
	}

	for _, desc := range c.boolMetrics {
		ch <- desc
	}

	c.collectorScrapeStatus.Describe(ch)
}

// Collect fetches BGP info and sends metrics.
func (c *BgpCollector) Collect(ch chan<- prometheus.Metric) {
	cctx, cancel := context.WithCancel(c.ctx)
	defer cancel()

	bgpData, err := c.panosClient.GetBGPInfo(cctx)
	if err != nil {
		log.Errorf("Error fetching BGP info for firewall %s with command %q: %v", c.panosClient.Host, panos.ShowBGPInfoCommand, err)
		c.collectorScrapeStatus.WithLabelValues("bgp").Set(float64(0))
		c.collectorScrapeStatus.Collect(ch)
		return
	}

	for _, peer := range bgpData.Result.Entries {
		labelValues := []string{
			peer.Peer,
			stripPort(peer.PeerAddress),
			stripPort(peer.LocalAddress),
			fmt.Sprintf("%d", peer.RemoteAS),
			peer.VR,
			peer.PeerGroup,
		}

		sessionUp := 0
		if peer.Status == "Established" {
			sessionUp = 1
		}
		ch <- prometheus.MustNewConstMetric(c.sessionUp, prometheus.GaugeValue, float64(sessionUp), labelValues...)

		infoLabelValues := append(labelValues, peer.Status, peer.PeeringType, peer.PeerRouterID)
		ch <- prometheus.MustNewConstMetric(c.info, prometheus.GaugeValue, 1, infoLabelValues...)

		numericValues := map[string]float64{
			"MsgUpdateIn":          float64(peer.MsgUpdateIn),
			"MsgUpdateOut":         float64(peer.MsgUpdateOut),
			"MsgTotalIn":           float64(peer.MsgTotalIn),
			"MsgTotalOut":          float64(peer.MsgTotalOut),
			"LastUpdateAge":        float64(peer.LastUpdateAge),
			"StatusFlapCounts":     float64(peer.StatusFlapCounts),
			"EstablishedCounts":    float64(peer.EstablishedCounts),
			"ORFEntryReceived":     float64(peer.ORFEntryReceived),
			"HoldTime":             float64(peer.HoldTime),
			"Keepalive":            float64(peer.Keepalive),
			"ConnectRetryInterval": float64(peer.ConnectRetryInterval),
			"OpenDelay":            float64(peer.OpenDelay),
			"IdleHold":             float64(peer.IdleHold),
			"PrefixLimit":          float64(peer.PrefixLimit),
		}
		for k, v := range numericValues {
			ch <- prometheus.MustNewConstMetric(c.numericMetrics[k], prometheus.GaugeValue, v, labelValues...)
		}

		boolValues := map[string]float64{
			"PasswordSet":       boolToFloat(peer.PasswordSet),
			"Passive":           boolToFloat(peer.Passive),
			"RemovePrivateAS":   boolToFloat(peer.Config.RemovePrivateAS),
			"NexthopSelf":       boolToFloat(peer.NexthopSelf),
			"NexthopThirdparty": boolToFloat(peer.NexthopThirdparty),
			"NexthopPeer":       boolToFloat(peer.NexthopPeer),
			"SameConfederation": boolToFloat(peer.SameConfederation),
			"AggregateConfedAS": boolToFloat(peer.AggregateConfedAS),
			"ReflectorClient":   boolToFloat(peer.ReflectorClient),
		}
		for k, v := range boolValues {
			ch <- prometheus.MustNewConstMetric(c.boolMetrics[k], prometheus.GaugeValue, v, labelValues...)
		}

		for _, pc := range peer.PrefixCounters {
			pcLabelValues := append(labelValues, pc.AFISAFI)

			ch <- prometheus.MustNewConstMetric(c.numericMetrics["PrefixIncomingTotal"], prometheus.GaugeValue, float64(pc.IncomingTotal), pcLabelValues...)
			ch <- prometheus.MustNewConstMetric(c.numericMetrics["PrefixIncomingAccepted"], prometheus.GaugeValue, float64(pc.IncomingAccepted), pcLabelValues...)
			ch <- prometheus.MustNewConstMetric(c.numericMetrics["PrefixIncomingRejected"], prometheus.GaugeValue, float64(pc.IncomingRejected), pcLabelValues...)
			ch <- prometheus.MustNewConstMetric(c.numericMetrics["PrefixPolicyRejected"], prometheus.GaugeValue, float64(pc.PolicyRejected), pcLabelValues...)
			ch <- prometheus.MustNewConstMetric(c.numericMetrics["PrefixOutgoingTotal"], prometheus.GaugeValue, float64(pc.OutgoingTotal), pcLabelValues...)
			ch <- prometheus.MustNewConstMetric(c.numericMetrics["PrefixOutgoingAdvertised"], prometheus.GaugeValue, float64(pc.OutgoingAdvertised), pcLabelValues...)
		}
	}

	c.collectorScrapeStatus.WithLabelValues("bgp").Set(float64(1))
	c.collectorScrapeStatus.Collect(ch)
}

func stripPort(address string) string {
	host, _, err := net.SplitHostPort(address)
	if err == nil {
		return host
	}

	if strings.Count(address, ":") == 1 {
		if idx := strings.Index(address, ":"); idx >= 0 {
			return address[:idx]
		}
	}

	return address
}
