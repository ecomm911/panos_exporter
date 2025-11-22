package collector

import (
	"context"
	"fmt"

	"github.com/jenningsloy318/panos_exporter/panos"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/common/log"
)

// BgpCollector collects BGP metrics
type BgpCollector struct {
	ctx         context.Context
	panosClient *panos.PaloAlto
	namespace   string

	up *prometheus.Desc

	// Metric descriptors
	numericMetrics map[string]*prometheus.Desc
	boolMetrics    map[string]*prometheus.Desc
	stringMetrics  map[string]*prometheus.Desc

	collectorScrapeStatus *prometheus.GaugeVec
}

// NewBGPCollector creates a new collector
func NewBGPCollector(ctx context.Context, namespace string, panosClient *panos.PaloAlto) *BgpCollector {
	labelNames := []string{"peer_address", "local_address", "remote_as", "vr"}

	c := &BgpCollector{
		ctx:         ctx,
		panosClient: panosClient,
		namespace:   namespace,
		up: prometheus.NewDesc(
			prometheus.BuildFQName(namespace, "bgp", "up"),
			"Was the BGP scrape successful",
			nil, nil,
		),
		numericMetrics: make(map[string]*prometheus.Desc),
		boolMetrics:    make(map[string]*prometheus.Desc),
		stringMetrics:  make(map[string]*prometheus.Desc),
		collectorScrapeStatus: prometheus.NewGaugeVec(
			prometheus.GaugeOpts{
				Namespace: namespace,
				Name:      "collector_scrape_status",
				Help:      "collector_scrape_status",
			}, []string{"collector"},
		),
	}

	// Standard numeric metrics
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

	// Prefix counter metrics (with afi_safi as an additional label)
	prefixMetricFields := []string{
		"PrefixIncomingTotal", "PrefixIncomingAccepted", "PrefixIncomingRejected",
		"PrefixPolicyRejected", "PrefixOutgoingTotal", "PrefixOutgoingAdvertised",
	}
	for _, f := range prefixMetricFields {
		snake := camelToSnake(f)
		labels := append(labelNames, "afi_safi")
		c.numericMetrics[f] = prometheus.NewDesc(
			prometheus.BuildFQName(namespace, "bgp", snake),
			fmt.Sprintf("BGP prefix counter %s", snake),
			labels, nil,
		)
	}

	// Boolean metric descriptors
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

	// String indicator metrics
	stringFields := []string{
		"Status", "Peer", "PeeringType", "PeerGroup", "PeerRouterID", "LastError",
	}
	for _, f := range stringFields {
		snake := camelToSnake(f)
		labels := append(labelNames, snake)
		c.stringMetrics[f] = prometheus.NewDesc(
			prometheus.BuildFQName(namespace, "bgp", snake),
			fmt.Sprintf("BGP string indicator %s", snake),
			labels, nil,
		)
	}

	// PeerCapability (two extra labels: capability, value)
	c.stringMetrics["PeerCapability"] = prometheus.NewDesc(
		prometheus.BuildFQName(namespace, "bgp", "peer_capability"),
		"BGP peer capabilities",
		append(labelNames, "capability", "value"),
		nil,
	)

	return c
}

// Describe sends all metric descriptors to Prometheus
func (c *BgpCollector) Describe(ch chan<- *prometheus.Desc) {
	// General status metric
	ch <- c.up

	// Numeric metrics (including prefix counters)
	for _, desc := range c.numericMetrics {
		ch <- desc
	}

	// Boolean metrics
	for _, desc := range c.boolMetrics {
		ch <- desc
	}

	// String indicator metrics (including PeerCapability with extra labels)
	for _, desc := range c.stringMetrics {
		ch <- desc
	}

	// Internal scrape status
	c.collectorScrapeStatus.Describe(ch)
}

// Collect fetches BGP info and sends metrics
func (c *BgpCollector) Collect(ch chan<- prometheus.Metric) {
	cctx, cancel := context.WithCancel(c.ctx)
	defer cancel()

	bgpData, err := c.panosClient.GetBGPInfo(cctx)
	if err != nil {
		log.Errorf("Error fetching BGP info: %v", err)
		ch <- prometheus.MustNewConstMetric(c.up, prometheus.GaugeValue, 0)
		return
	}
	ch <- prometheus.MustNewConstMetric(c.up, prometheus.GaugeValue, 1)

	for _, peer := range bgpData.Result.Entries {
		labelValues := []string{
			peer.PeerAddress,
			peer.LocalAddress,
			fmt.Sprintf("%d", peer.RemoteAS),
			peer.VR,
		}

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
			func() {
				defer func() {
					if r := recover(); r != nil {
						log.Errorf(
							"Failed metric %s with labels %v and value %v: %v",
							k, labelValues, v, r,
						)
					}
				}()
				ch <- prometheus.MustNewConstMetric(c.numericMetrics[k], prometheus.GaugeValue, v, labelValues...)
			}()
		}

		// Boolean values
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

		// String values (labels, like status/peer info)
		stringValues := map[string]string{
			"Status":       peer.Status,
			"Peer":         peer.Peer,
			"PeeringType":  peer.PeeringType,
			"PeerGroup":    peer.PeerGroup,
			"PeerRouterID": peer.PeerRouterID,
			"LastError":    peer.LastError,
		}
		for k, v := range stringValues {
			stringLabelValues := append(labelValues, v)
			ch <- prometheus.MustNewConstMetric(c.stringMetrics[k], prometheus.GaugeValue, 1, stringLabelValues...)
		}

		// Capabilities (multiple entries)
		for _, cap := range peer.PeerCapability {
			capLabelValues := append(labelValues, cap.Capability, cap.Value)
			ch <- prometheus.MustNewConstMetric(c.stringMetrics["PeerCapability"], prometheus.GaugeValue, 1, capLabelValues...)
		}

		// Prefix counters per AFI/SAFI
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
